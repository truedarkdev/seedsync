# Copyright 2017, Inderpreet Singh, All rights reserved.

import logging
import os
import shutil
import sys
import tempfile
import time
import unittest
import json
from dataclasses import replace
from pathlib import Path
from typing import Optional
from unittest.mock import MagicMock, patch
from datetime import datetime
from threading import RLock
from types import SimpleNamespace

from system import SystemFile, SystemScanner
from lftp import Lftp, LftpJobStatus, LftpJobStatusParser
from model import ActiveProgressOverlay, ModelError, ModelFile, Model
from controller.model_query import ModelReads
from controller import placement_publication
from controller import Controller, ModelBuilder
from controller.effective_local_source import (
    inspect_split_source_presence, matches_exact_remote_leaf, merge_split_local_tree, prove_split_source,
)
from controller.scan import LocalScanner, MultiPathLocalScanner
from controller.persist_keys import model_marker_ids
from controller.model_builder import (
    _RecentLiveTransferSnapshot, _TransferState,
)
from controller.retained_transfer_progress import RetainedProgressEviction, coalesce_resumed_progress
from controller.startup_resume import (
    SavedFolderQueueStatus, SavedFolderRequest, SavedFolderSource, VerifiedSavedFolderProgress,
)
from controller.extract import ExtractStatus
from controller.validate import ValidateStatus
from web.serialize.serialize_model import SerializeModel
from common.breadcrumb_trace import BreadcrumbTraceCollector, opaque_trace_correlation, trace_session_digest
from common.performance_diagnostics import (
    COUNTER_PAIR_SAFETY_REJECT_STATUS_ONLY_NAME,
    COUNTER_PAIR_SAFETY_REJECT_ACTIVE_ONLY_NAME,
    COUNTER_PAIR_SAFETY_REJECT_EXTRACTED_BARE_MARKER,
    DURATION_MODEL_BUILDER_SET_ACTIVE_FILES,
    DURATION_MODEL_BUILDER_SET_LFTP_STATUSES,
    DURATION_MODEL_BUILDER_SET_LOCAL_FILES,
    DURATION_MODEL_BUILDER_SET_REMOTE_FILES,
    DURATION_MODEL_BUILDER_SET_STOPPED_FILES,
    MODEL_BUILDER_INVALIDATION_ACTIVE_FILES,
    MODEL_BUILDER_INVALIDATION_CLEAR,
    MODEL_BUILDER_INVALIDATION_CONFIRMED_LOCAL_DELETIONS,
    MODEL_BUILDER_INVALIDATION_DOWNLOADED_FILES,
    MODEL_BUILDER_INVALIDATION_DOWNLOADED_TIMESTAMPS,
    MODEL_BUILDER_INVALIDATION_EXPLICIT,
    MODEL_BUILDER_INVALIDATION_EXTRACTED_FILES,
    MODEL_BUILDER_INVALIDATION_EXTRACT_STATUSES,
    MODEL_BUILDER_INVALIDATION_FINAL_MOVE_SUCCEEDED_FILES,
    MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
    MODEL_BUILDER_INVALIDATION_LOCAL_FILES,
    MODEL_BUILDER_INVALIDATION_LOCAL_ROOT_PATHS,
    MODEL_BUILDER_INVALIDATION_MOVE_FAILED_FILES,
    MODEL_BUILDER_INVALIDATION_REMOTE_FILES,
    MODEL_BUILDER_INVALIDATION_STOPPED_FILES,
    MODEL_BUILDER_INVALIDATION_UNKNOWN_LOCAL_PAIRS,
    MODEL_BUILDER_INVALIDATION_VALIDATION_STATUSES,
    PerformanceDiagnosticsCollector,
)


class TestModelBuilder(unittest.TestCase):
    def test_child_render_keeps_existing_equality_for_nonstandard_string_names(self):
        class NamedWithHash(str):
            def __new__(cls, name, key):
                value = super().__new__(cls, name)
                value.key = key
                return value

            def __hash__(self):
                return self.key

        root = SystemFile("selected", 2, True)
        root.path_pair_id = "pair-a"
        root.add_child(SystemFile(NamedWithHash("same.bin", 11), 1))
        root.add_child(SystemFile(NamedWithHash("same.bin", 22), 1))
        self.model_builder.set_remote_files([root])

        with self.assertRaisesRegex(ValueError, "Cannot add child more than once"):
            self.model_builder.build_model()

    def test_child_render_retains_union_order_and_links(self):
        pair_id = "pair-a"
        remote_names, local_names = ["z.bin", "shared.bin", "a.bin"], ["shared.bin", "local.bin"]
        remote = SystemFile("selected", len(remote_names), True)
        local = SystemFile(remote.name, len(local_names), True)
        for root, names in ((remote, remote_names), (local, local_names)):
            root.path_pair_id = pair_id
            for name in names:
                root.add_child(SystemFile(name, 1))
        self.model_builder.set_remote_files([remote])
        self.model_builder.set_local_files([local])
        root_id = ModelFile.build_file_id(remote.name, pair_id)
        root = self.model_builder.build_model().get_file(root_id)

        children = root.get_children()
        self.assertEqual(list(set(dict.fromkeys(remote_names)).union(dict.fromkeys(local_names))),
                         [child.name for child in children])
        self.assertTrue(all(child.parent is root and child.file_id ==
                            ModelFile.build_file_id(os.path.join(root.name, child.name), pair_id) for child in children))
        with self.assertRaisesRegex(ValueError, "Cannot add child more than once"):
            root.add_child(ModelFile("shared.bin", False))

    @unittest.skipIf(os.name == "nt", "Requires native durable file acknowledgement")
    def test_input_arbitration_witness_retains_actual_build_call_and_fill(self):
        with tempfile.TemporaryDirectory() as path:
            collector = BreadcrumbTraceCollector(lambda: True, max_entries=128,
                policy={"default": "off", "rules": {"scan.authority": "info"}},
                durable_enabled=True, durable_path=path)
            self.addCleanup(collector.close)
            builder = self.model_builder
            remote = SystemFile("input-root", 100, True)
            remote.add_child(SystemFile("payload.bin", 100, False))
            local = SystemFile("input-root", 40, True)
            local.add_child(SystemFile("payload.bin", 40, False))
            builder.set_remote_files([remote])
            builder.set_local_files([local])
            builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
            local_scan_tick = {
                "p": True, "m": "progressive", "s": "0123456789ab", "g": 2 ** 53 + 3,
                "pr": True, "f": False, "fa": False, "fu": False, "na": False,
            }
            builder.set_stop_resume_trace_cycle_context({"local_scan_tick": local_scan_tick})
            first = builder.build_model()
            self.assertIs(first, builder.build_model())  # Cached reads create no invented build.
            active = SystemFile("input-root", 100, True)
            active.add_child(SystemFile("payload.bin", 100, False))
            builder.set_active_files([active])
            second = builder.build_model()
            self.assertTrue(collector.flush_durable(2.0))
            with open(os.path.join(path, "breadcrumbs.jsonl"), encoding="utf-8") as handle:
                rows = [json.loads(line) for line in handle if line.strip()]
            rows = [row for row in rows if row.get("message") == "input_arbitration_witness"]
            print("INPUT_WITNESS_FINALIZED=" + json.dumps(rows, sort_keys=True))
            roots = [row for row in rows if row["details"]["phase"] == "root_fill"]
            self.assertEqual(8, len(rows))
            self.assertEqual(2, len(roots))
            self.assertEqual(["local", "active"], [row["details"]["selection"] for row in roots])
            self.assertNotEqual(roots[0]["corr_id"], roots[1]["corr_id"])
            self.assertEqual(roots[0]["details"]["root_id"], roots[1]["details"]["root_id"])
            for root_row, model in zip(roots, (first, second)):
                related = [row for row in rows if row["corr_id"] == root_row["corr_id"]]
                self.assertEqual(["remote_leaf_fill", "root_source", "root_fill", "summary"],
                                 [row["details"]["phase"] for row in related])
                filled = model.get_file("input-root")
                self.assertEqual(root_row["details"]["root_id"], root_row["details"]["subject_id"])
                self.assertEqual(filled.local_size, root_row["details"]["filled_local_size"])
                leaf = next(row for row in related if row["details"]["phase"] == "remote_leaf_fill")
                self.assertEqual(leaf["details"]["root_id"], root_row["details"]["root_id"])
                self.assertEqual(filled.get_children()[0].local_size, leaf["details"]["filled_local_size"])
                self.assertEqual("root", leaf["details"]["input_scope"])
                self.assertFalse(root_row["details"]["active_generation_known"])
                self.assertIsNone(root_row["details"]["local_proof_generation"])
                self.assertFalse(root_row["details"]["local_proof_generation_known"])
                source = next(row for row in related if row["details"]["phase"] == "root_source")
                self.assertEqual(root_row["details"]["root_id"], source["details"]["root_id"])
                self.assertEqual({"lo", "ps", "pb"}, set(source["details"]["p"]))
                self.assertEqual(local_scan_tick, source["details"]["local_scan_tick"])
                self.assertEqual(opaque_trace_correlation(
                    "system-root-object|{}".format(id(local))
                ), source["details"]["p"]["lo"])
                self.assertIsNone(source["details"]["p"]["ps"])
                self.assertIsNone(source["details"]["p"]["pb"])
            for row in rows:
                self.assertNotIn("input-root", json.dumps(row))
                self.assertNotIn("payload.bin", json.dumps(row))
                self.assertLess(len(json.dumps(row)), 4096)

    def test_input_arbitration_witness_bounds_root_and_leaf_rows(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=128,
            policy={"default": "off", "rules": {"scan.authority": "info"}})
        self.addCleanup(collector.close)
        roots = []
        for index in range(6):
            root = SystemFile("bounded-root-{}".format(index), 12, True)
            for child in range(12):
                root.add_child(SystemFile("leaf-{}.bin".format(child), 1, False))
            roots.append(root)
        self.model_builder.set_remote_files(roots)
        self.model_builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
        self.model_builder.build_model()
        rows = [row for row in self.__trace_entries(collector, True)
                if row["message"] == "input_arbitration_witness"]
        summary = next(row["details"] for row in rows if row["details"]["phase"] == "summary")
        self.assertEqual(4, summary["root_rows_sampled"])
        self.assertEqual(2, summary["root_rows_omitted"])
        self.assertEqual(8, summary["remote_leaf_rows_sampled"])
        self.assertEqual(64, summary["remote_leaf_rows_omitted"])
        for key in ("filled_transferred_size", "filled_state", "filled_remote_transferable"):
            self.assertNotIn(key, summary)
        self.assertEqual(17, len(rows))
        root_rows = [row for row in rows if row["details"]["phase"] == "root_fill"]
        source_rows = [row for row in rows if row["details"]["phase"] == "root_source"]
        leaf_rows = [row for row in rows if row["details"]["phase"] == "remote_leaf_fill"]
        self.assertEqual(4, len(root_rows))
        self.assertEqual(4, len(source_rows))
        self.assertEqual(4, len({row["details"]["subject_id"] for row in root_rows}))
        self.assertEqual(8, len(leaf_rows))
        self.assertEqual(4, len({row["details"]["subject_id"] for row in source_rows}))
        self.assertEqual(8, len({row["details"]["subject_id"] for row in leaf_rows}))
        self.assertEqual(1, len({row["corr_id"] for row in rows}))
        self.assertEqual({"scan.authority"}, {row.get("category") for row in rows})
        self.assertTrue(all(row.get("corr_id") == row.get("flow_id") for row in rows))
        self.assertEqual("summary", rows[-1]["details"]["phase"])
        self.assertTrue(all(set(row["details"]["p"]) == {"lo", "ps", "pb"} for row in source_rows))
        for row in root_rows:
            for key in ("filled_transferred_size", "filled_state", "filled_remote_transferable"):
                self.assertNotIn(key, row["details"])
        for row in leaf_rows:
            self.assertNotIn("split_candidate", row["details"])
            for key in ("filled_transferred_size", "filled_state", "filled_remote_transferable"):
                self.assertIn(key, row["details"])
            for key in (
                    "input_scope", "selection", "local_proof_generation",
                    "local_proof_generation_known", "active_generation_known"):
                self.assertIn(key, row["details"])
        self.assertEqual(0, collector.snapshot()["drops"]["policy"])

    def test_explicit_input_arbitration_targets_extend_root_sample_to_eight(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=64,
            policy={"default": "off", "rules": {"scan.authority": "info"}})
        self.addCleanup(collector.close)
        builder = ModelBuilder()
        roots = [SystemFile("selected-root-{}".format(index), 12, True) for index in range(10)]
        builder.set_remote_files(roots)
        builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
        target_ids = tuple(ModelFile.build_file_id(root.name, root.path_pair_id) for root in roots)

        builder.build_model(diagnostic_target_root_ids=target_ids)

        rows = [row for row in self.__trace_entries(collector, True)
                if row["message"] == "input_arbitration_witness"]
        summary = next(row["details"] for row in rows if row["details"]["phase"] == "summary")
        root_rows = [row for row in rows if row["details"]["phase"] == "root_fill"]
        source_rows = [row for row in rows if row["details"]["phase"] == "root_source"]
        expected_root_ids = {
            opaque_trace_correlation(file_id) for file_id in target_ids[:8]
        }
        self.assertEqual(8, summary["root_rows_sampled"])
        self.assertEqual(2, summary["root_rows_omitted"])
        self.assertEqual(8, len(root_rows))
        self.assertEqual(8, len(source_rows))
        self.assertEqual(expected_root_ids, {row["details"]["root_id"] for row in root_rows})
        self.assertEqual(expected_root_ids, {row["details"]["root_id"] for row in source_rows})
        self.assertEqual(17, len(rows))
        self.assertEqual({"scan.authority"}, {row.get("category") for row in rows})
        self.assertEqual(0, collector.snapshot()["drops"]["policy"])

    def test_root_source_witness_binds_exact_builder_local_object_and_cache_hit_is_semantic_noop(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=32,
            policy={"default": "off", "rules": {"scan.authority": "info"}})
        self.addCleanup(collector.close)
        builder = ModelBuilder()
        local = SystemFile("opaque-root", 3, True)
        local.path_pair_id = "pair"
        builder.set_local_files([local])
        file_id = ModelFile.build_file_id(local.name, local.path_pair_id)
        builder.adopt_local_root_scan_sources({file_id: (local, "opaque-session", 9)})
        builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())

        first = builder.build_model(diagnostic_target_root_ids=(file_id,))
        first_root = first.get_file(file_id)
        first_contents = (first_root.local_present, first_root.remote_present, first_root.local_size)
        self.assertIs(first, builder.build_model(diagnostic_target_root_ids=(file_id,)))
        cached_root = first.get_file(file_id)
        self.assertEqual(first_contents, (cached_root.local_present, cached_root.remote_present,
                                          cached_root.local_size))
        rows = [row for row in self.__trace_entries(collector, True)
                if row["message"] == "input_arbitration_witness" and
                row["details"]["phase"] == "root_source"]
        self.assertEqual(2, len(rows))
        for row in rows:
            facts = row["details"]["p"]
            self.assertEqual({"lo", "ps", "pb"}, set(facts))
            self.assertEqual(opaque_trace_correlation("system-root-object|{}".format(id(local))), facts["lo"])
            self.assertEqual(trace_session_digest("opaque-session"), facts["ps"])
            self.assertTrue(facts["pb"])
            self.assertNotIn("opaque-root", json.dumps(row))
            self.assertNotIn("opaque-session", json.dumps(row))

    def test_input_arbitration_witness_split_and_active_sampling_priority(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=128,
            policy={"default": "off", "rules": {"scan.authority": "info"}})
        self.addCleanup(collector.close)
        self.model_builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
        self.test_active_staging_overlay_preserves_verified_split_root_final_leaves_and_completion()
        rows = [row for row in self.__trace_entries(collector, True)
                if row["message"] == "input_arbitration_witness"]
        root_row = next(row for row in rows if row["details"]["phase"] == "root_fill")
        self.assertEqual("split", root_row["details"]["selection"])
        self.assertTrue(any(row["details"]["phase"] == "remote_leaf_fill" and
                            row["corr_id"] == root_row["corr_id"] for row in rows))

        builder = ModelBuilder()
        roots = [SystemFile("ordinary-{}".format(index), 0, True) for index in range(6)]
        selected = SystemFile("active-priority", 1, True)
        selected.add_child(SystemFile("payload.bin", 1, False))
        roots.append(selected)
        builder.set_remote_files(roots)
        active = SystemFile("active-priority", 1, True)
        active.add_child(SystemFile("payload.bin", 1, False))
        builder.set_active_files([active])
        other = BreadcrumbTraceCollector(lambda: True, max_entries=128,
            policy={"default": "off", "rules": {"scan.authority": "info"}})
        self.addCleanup(other.close)
        builder.set_stop_resume_trace_breadcrumb(other.create_emitter())
        builder.build_model()
        rows = [row for row in self.__trace_entries(other, True)
                if row["message"] == "input_arbitration_witness"]
        root_rows = [row for row in rows if row["details"]["phase"] == "root_fill"]
        self.assertEqual(1, len(root_rows))
        self.assertEqual("active", root_rows[0]["details"]["selection"])
        summary = next(row["details"] for row in rows if row["details"]["phase"] == "summary")
        self.assertEqual(6, summary["root_rows_omitted"])

    def test_input_arbitration_witness_records_selection_guard_results_and_short_circuits(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=32,
            policy={"default": "off", "rules": {"scan.authority": "info"}})
        self.addCleanup(collector.close)
        builder = ModelBuilder()
        builder.set_base_logger(self.model_builder.logger)
        remote = SystemFile("private-root", 35_750_000_000, True, mtime_ns=20_000_000_000)
        remote.add_child(SystemFile("candidate.bin", 35_750_000_000, False,
                                    mtime_ns=20_000_000_000))
        local = SystemFile("private-root", 35_750_000_000, True, mtime_ns=10_000_000_000)
        local.add_child(SystemFile("candidate.bin", 35_750_000_000, False,
                                   mtime_ns=10_000_000_000))
        active = SystemFile("private-root", 2_980_000_000, True, is_staging=True)
        active.add_child(SystemFile("candidate.bin", 2_980_000_000, False, is_staging=True))
        builder.set_remote_files([remote])
        builder.set_local_files([local])
        builder.set_active_files([active])
        builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())

        built = builder.build_model()
        self.assertEqual(2_980_000_000, built.get_file("private-root").local_size)
        rows = [row for row in self.__trace_entries(collector, True)
                if row["message"] == "input_arbitration_witness" and
                row["details"]["phase"] == "root_fill"]
        self.assertEqual(1, len(rows))
        details = rows[0]["details"]
        self.assertEqual("active_selected", details["selection_reason"])
        for key in (
                "input_scope", "selection", "local_proof_generation",
                "local_proof_generation_known", "active_generation_known"):
            self.assertIn(key, details)
        for key in ("filled_transferred_size", "filled_state", "filled_remote_transferable"):
            self.assertNotIn(key, details)
        for key in ("filled_local_present", "filled_remote_present", "filled_local_size", "filled_remote_size"):
            self.assertIn(key, details)
        guards = details["selection_guards"]
        self.assertFalse(guards["sd"])
        self.assertFalse(guards["cd"])
        self.assertIsNone(guards["sv"])
        self.assertTrue(guards["lce"])
        self.assertTrue(guards["sga"])
        self.assertTrue(guards["rn"])
        self.assertEqual({
            "lp": True, "lb": 35_750_000_000, "ls": False,
            "ap": True, "ab": 2_980_000_000, "as": True,
            "rp": True, "rb": 35_750_000_000, "rd": True,
        }, details["source_inputs"])
        self.assertEqual("scan.authority", rows[0].get("category"))
        self.assertEqual(rows[0]["corr_id"], rows[0].get("flow_id"))
        self.assertEqual(details["root_id"], details["subject_id"])
        self.assertEqual(0, collector.snapshot()["drops"]["policy"])
        serialized = json.dumps(rows)
        self.assertNotIn("private-root", serialized)
        self.assertNotIn("candidate.bin", serialized)

    def test_input_arbitration_witness_captures_split_candidate_identity_without_rewalking(self):
        cases = (
            ("fractional_same_second", 9_007_200_000_000_000,
             9_007_200_500_000_000, False, True),
            ("missing_mtime", None, None, False, False),
        )
        for case, local_mtime, remote_mtime, strict_expected, portable_expected in cases:
            with self.subTest(case=case):
                collector = BreadcrumbTraceCollector(lambda: True, max_entries=32,
                    policy={"default": "off", "rules": {"scan.authority": "info"}})
                self.addCleanup(collector.close)
                builder = ModelBuilder()
                builder.set_base_logger(self.model_builder.logger)
                remote = SystemFile("private-root", 200, True)
                remote_candidate = SystemFile("candidate.bin", 100, False, mtime_ns=remote_mtime)
                remote.add_child(remote_candidate)
                remote.add_child(SystemFile("partial.bin", 100, False, is_staging=True))
                local = SystemFile("private-root", 110, True)
                local.add_child(SystemFile("candidate.bin", 100, False, mtime_ns=local_mtime))
                local.add_child(SystemFile("partial.bin", 10, False, is_staging=True))
                active = SystemFile("private-root", 20, True, is_staging=True)
                active.add_child(SystemFile("partial.bin", 20, False, is_staging=True))
                builder.set_remote_files([remote])
                builder.set_local_files([local])
                builder.set_active_files([active])
                builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
                builder.build_model()

                witness_rows = [row for row in self.__trace_entries(collector, True)
                                if row["message"] == "input_arbitration_witness"]
                rows = [row for row in witness_rows if row["details"]["phase"] == "remote_leaf_fill"]
                self.assertTrue(rows)
                candidate_events = [row for row in rows
                                    if row["details"].get("split_candidate", {}).get("local_present") is True]
                candidate_rows = [row["details"]["split_candidate"] for row in rows
                                  if row["details"].get("split_candidate", {}).get("local_present") is True]
                self.assertEqual(1, len(candidate_events))
                self.assertEqual(1, len(candidate_rows))
                self.assertEqual("scan.authority", candidate_events[0].get("category"))
                self.assertEqual("model_builder_input_arbitration", candidate_events[0].get("stage"))
                self.assertEqual("diagnostic", candidate_events[0].get("event_type"))
                self.assertEqual(candidate_events[0].get("corr_id"), candidate_events[0].get("flow_id"))
                self.assertEqual(0, collector.snapshot()["drops"]["policy"])
                root_event = next(row for row in witness_rows
                                  if row["details"]["phase"] == "root_fill" and
                                  row["corr_id"] == candidate_events[0]["corr_id"])
                self.assertEqual("scan.authority", root_event.get("category"))
                self.assertEqual("model_builder_input_arbitration", root_event.get("stage"))
                self.assertEqual("diagnostic", root_event.get("event_type"))
                self.assertEqual(root_event.get("corr_id"), root_event.get("flow_id"))
                self.assertEqual(root_event["details"]["root_id"], candidate_events[0]["details"]["root_id"])
                for key in (
                        "input_scope", "selection", "local_proof_generation",
                        "local_proof_generation_known", "active_generation_known"):
                    self.assertIn(key, root_event["details"])
                    self.assertNotIn(key, candidate_events[0]["details"])
                self.assertIn("root_id", candidate_events[0]["details"])
                for key in ("filled_transferred_size", "filled_state", "filled_remote_transferable"):
                    self.assertNotIn(key, candidate_events[0]["details"])
                for key in ("filled_local_present", "filled_remote_present", "filled_local_size", "filled_remote_size"):
                    self.assertIn(key, candidate_events[0]["details"])
                details = candidate_rows[0]
                self.assertEqual({
                    "local_present", "local_size", "local_mtime_ns", "local_mtime_known",
                    "remote_size", "remote_mtime_ns", "remote_mtime_known", "strict_verified",
                    "portable_queue_exclusion_match", "provenance", "local_object_ref",
                    "local_is_staging", "local_has_staging_origin", "local_has_staging_collision",
                    "local_collision_scope",
                }, set(details))
                self.assertRegex(details["local_object_ref"], r"^[0-9a-f]{16}$")
                self.assertIs(details["local_is_staging"], False)
                self.assertIsNone(details["local_has_staging_origin"])
                self.assertIs(details["local_has_staging_collision"], False)
                self.assertEqual("unknown", details["local_collision_scope"])
                self.assertEqual("100", details["local_size"])
                self.assertEqual("100", details["remote_size"])
                self.assertEqual(strict_expected, details["strict_verified"])
                self.assertEqual(portable_expected, details["portable_queue_exclusion_match"])
                self.assertEqual("split_candidate_local", details["provenance"])
                self.assertEqual(local_mtime is not None, details["local_mtime_known"])
                self.assertEqual(remote_mtime is not None, details["remote_mtime_known"])
                if local_mtime is not None:
                    self.assertEqual(str(local_mtime), details["local_mtime_ns"])
                    self.assertEqual(str(remote_mtime), details["remote_mtime_ns"])
                    self.assertGreater(local_mtime, 2 ** 53)
                else:
                    self.assertIsNone(details["local_mtime_ns"])
                    self.assertIsNone(details["remote_mtime_ns"])
                serialized = json.dumps(rows)
                self.assertNotIn("private-root", serialized)
                self.assertNotIn("candidate.bin", serialized)

    def test_input_arbitration_witness_disabled_and_failing_diagnostics_preserve_build(self):
        def build(emitter, target_ids, local_scan_tick=None):
            builder = ModelBuilder()
            builder.set_base_logger(self.model_builder.logger)
            remote = SystemFile("neutral-root", 10, True)
            remote.add_child(SystemFile("payload.bin", 10, False))
            builder.set_remote_files([remote])
            builder.set_stop_resume_trace_breadcrumb(emitter)
            builder.set_stop_resume_trace_cycle_context({"local_scan_tick": local_scan_tick})
            root = builder.build_model(diagnostic_target_root_ids=target_ids).get_file("neutral-root")
            return (root.state, root.local_present, root.remote_size, root.complete_local_coverage)
        target_ids = (ModelFile.build_file_id("neutral-root", None),)
        tick = {"p": True, "m": "legacy", "s": "0123456789ab", "g": 1,
                "pr": False, "f": True, "fa": False, "fu": True, "na": True}
        baseline = build(None, target_ids, tick)
        class Disabled:
            def is_effectively_enabled(self, category, level="info"):
                return False
            def record(self, *args, **kwargs):
                raise AssertionError("disabled emission")
        with patch("controller.input_arbitration_witness.InputArbitrationWitness.begin_root",
                   side_effect=AssertionError("disabled source facts")), \
             patch("controller.input_arbitration_witness.time.monotonic_ns", side_effect=AssertionError("disabled clock")):
            self.assertEqual(baseline, build(Disabled(), target_ids, tick))
        class Failing:
            def is_effectively_enabled(self, category, level="info"):
                return category == "scan.authority"
            def record(self, *args, **kwargs):
                raise RuntimeError("diagnostic sink failure")
        self.assertEqual(baseline, build(Failing(), target_ids, tick))
        with patch("controller.input_arbitration_witness.opaque_trace_correlation",
                   side_effect=RuntimeError("correlation failure")):
            self.assertEqual(baseline, build(Failing(), target_ids, tick))

    def setUp(self):
        logger = logging.getLogger(TestModelBuilder.__name__)
        handler = logging.StreamHandler(sys.stdout)
        logger.addHandler(handler)
        self.addCleanup(logger.removeHandler, handler)
        logger.setLevel(logging.DEBUG)
        formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(name)s - %(message)s")
        handler.setFormatter(formatter)
        self.model_builder = ModelBuilder()
        self.model_builder.set_base_logger(logger)

    def test_retained_extracted_inputs_do_not_alias_persist_marker_set(self):
        builder = self.model_builder
        first = ModelFile.build_file_id("archive-a", "history")
        second = ModelFile.build_file_id("archive-b", "history")
        extracted = {first}
        builder.set_extracted_files(extracted)
        owned_inputs = builder._ModelBuilder__extracted_files
        builder.build_model()
        extracted.add(second)
        self.assertEqual(owned_inputs, {first})

        builder.set_extracted_files(extracted)
        self.assertEqual(builder._ModelBuilder__extracted_files, {first, second})
        token, (reason, _) = next(iter(builder._ModelBuilder__pending_invalidation_tokens.items()))
        self.assertIsInstance(token, int)
        self.assertEqual(reason, MODEL_BUILDER_INVALIDATION_EXTRACTED_FILES)

    def test_pending_local_file_render_matches_normal_publication_without_mutating_sources(self):
        builder = self.model_builder
        pair = "source"
        builder.set_local_root_paths({pair: "/final/source"}, {pair: "/stage/source"})
        existing = SystemFile("existing.bin", 50)
        addition = SystemFile(
            "new.bin", 123, time_created=datetime.fromisoformat("2026-01-02T03:04:05"),
            time_modified=datetime.fromisoformat("2026-01-02T03:04:06+01:00"),
            mtime_ns=1_767_320_646_000_000_000, has_staging_origin=False,
        )
        addition.active_stat_witness = (1, 42, 0o100644, 1, "named_ctime")
        existing.path_pair_id = addition.path_pair_id = pair
        addition.path_pair_name = "Source"
        file_id = ModelFile.build_file_id(addition.name, pair)
        builder.set_local_files([existing])
        builder.record_local_inventory_completion({pair})
        live = builder.build_model()

        snapshot = builder.snapshot_new_local_file_renderer(addition)
        self.assertIsNotNone(snapshot)
        renderer, captured = snapshot
        self.assertIsNot(captured, addition)
        self.assertEqual(captured.active_stat_witness, addition.active_stat_witness)
        rendered = renderer.build_model()
        self.assertTrue(builder.new_local_render_matches(addition, captured, rendered))
        self.assertFalse(live.has_root_file(file_id))
        self.assertEqual(builder.local_source_roots_snapshot(), (existing,))

        addition.path_pair_name = "Changed"
        self.assertEqual(captured.path_pair_name, "Source")
        self.assertFalse(builder.new_local_render_matches(addition, captured, rendered))
        addition.path_pair_name = "Source"

        result = rendered.get_file(file_id)
        builder.install_new_local_file(addition)
        plan = live.prepare_owner_additions(rendered, frozenset({file_id}), 0)
        self.assertIsNotNone(plan)
        live.install_prevalidated_owner_additions(plan)
        _, inventories = builder.local_library_inventory_snapshot()
        self.assertEqual((inventories[pair].file_count, inventories[pair].size, inventories[pair].state),
                         (2, 173, "up_to_date"))
        builder.request_rebuild()
        self.assertEqual(result, builder.build_model().get_file(file_id))

        zero_bytes = SystemFile("empty.bin", 0)
        zero_bytes.path_pair_id = pair
        self.assertIsNone(builder.snapshot_new_local_file_renderer(zero_bytes))
        self.assertIsNone(builder.snapshot_new_local_file_renderer(addition))

    def test_pending_local_file_rejects_mutable_leaf_metadata(self):
        builder = self.model_builder
        pair = "source"
        builder.set_local_root_paths({pair: "/final/source"}, {pair: "/stage/source"})
        builder.set_local_files([])
        builder.record_local_inventory_completion({pair})
        addition = SystemFile("new.bin", 123)
        addition.path_pair_id = pair
        self.assertIsNotNone(builder.snapshot_new_local_file_renderer(addition))

        # A caller can construct shapes the production regular scanner never emits.
        addition.active_stat_witness = (1, 42, 0o100644, 1, ["mutable"])
        self.assertIsNone(builder.snapshot_new_local_file_renderer(addition))
        addition.active_stat_witness = None
        addition.children.append(SystemFile("unexpected.bin", 1))
        self.assertIsNone(builder.snapshot_new_local_file_renderer(addition))

    def test_split_root_positive_zero_percent_does_not_reset_same_job_floor(self):
        remote = SystemFile("sample-directory", 1000, True)
        previous = _RecentLiveTransferSnapshot(
            root_file_id="sample-directory", size_local=600, percent_local=60,
            speed=10, eta=40, lftp_job_id=7,
        )

        continued = ModelBuilder._ModelBuilder__combine_split_root_transfer_state(
            _TransferState(1, 900, 0, 10, 40), remote, None, previous, 7,
        )
        reset = ModelBuilder._ModelBuilder__combine_split_root_transfer_state(
            _TransferState(0, 900, 0, 10, 40), remote, None, previous, 8,
        )

        self.assertEqual(600, continued.size_local)
        self.assertEqual(0, reset.size_local)

    def test_finalizable_staging_leaf_candidates_ignore_active_sibling_and_require_identity(self):
        remote_root = SystemFile("release", 20, True)
        remote_root.add_child(SystemFile("complete.bin", 8, False, mtime_ns=1_000_000_000))
        remote_root.add_child(SystemFile("incomplete.bin", 12, False, mtime_ns=1_000_000_000))
        local_root = SystemFile("release", 20, True, is_staging=True)
        completed = SystemFile("complete.bin", 8, False, is_staging=True, mtime_ns=1_000_000_000)
        incomplete = SystemFile("incomplete.bin", 12, False, is_staging=True, mtime_ns=1_000_000_000)
        incomplete.status_sidecar_ready = True
        local_root.add_child(completed)
        local_root.add_child(incomplete)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

        self.assertEqual(
            (("release", "complete.bin"),),
            self.model_builder.get_finalizable_staging_leaf_candidates(),
        )

        mismatched_root = SystemFile("release", 20, True, is_staging=True)
        mismatched_root.add_child(SystemFile(
            "complete.bin", 8, False, is_staging=True, mtime_ns=2_000_000_000,
        ))
        mismatched_incomplete = SystemFile(
            "incomplete.bin", 12, False, is_staging=True, mtime_ns=1_000_000_000,
        )
        mismatched_incomplete.status_sidecar_ready = True
        mismatched_root.add_child(mismatched_incomplete)
        self.model_builder.set_local_files([mismatched_root])
        self.assertEqual((), self.model_builder.get_finalizable_staging_leaf_candidates())

    def test_finalizable_staging_leaf_candidates_reject_backslash_filename(self):
        remote_root = SystemFile("release", 8, True)
        remote_root.add_child(SystemFile("nested\\complete.bin", 8, False, mtime_ns=1))
        local_root = SystemFile("release", 8, True, is_staging=True)
        local_root.add_child(SystemFile("nested\\complete.bin", 8, False, is_staging=True, mtime_ns=1))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

        self.assertEqual((), self.model_builder.get_finalizable_staging_leaf_candidates())

    def test_finalizable_staging_leaf_reason_matches_authoritative_provider(self):
        root_id = ModelFile.build_file_id("release", "pair-a")
        reasons = {}
        for case in ("match", "missing", "type", "collision", "not_staging", "sidecar", "size", "mtime"):
            with self.subTest(case=case):
                remote_root = SystemFile("release", 10, True)
                remote_root.path_pair_id = "pair-a"
                remote_leaf = SystemFile("child.bin", 10, False, mtime_ns=2_000_000_000)
                remote_root.add_child(remote_leaf)
                local_root = SystemFile("release", 10, True, is_staging=True)
                local_root.path_pair_id = "pair-a"
                if case != "missing":
                    local_leaf = SystemFile(
                        "child.bin",
                        9 if case == "size" else 10,
                        case == "type",
                        is_staging=case != "not_staging",
                        mtime_ns=3_000_000_000 if case == "mtime" else 2_500_000_000,
                    )
                    local_leaf.status_sidecar_ready = case == "sidecar"
                    local_root.add_child(local_leaf)
                if case == "collision":
                    local_root.has_staging_collision = True
                self.model_builder.set_remote_files([remote_root])
                self.model_builder.set_local_files([local_root])

                reason = self.model_builder.get_finalizable_staging_leaf_candidate_reason(
                    root_id, "child.bin",
                )
                candidates = self.model_builder.get_finalizable_staging_leaf_candidates()
                reasons[case] = reason
                self.assertEqual(case == "match", reason == "match")
                self.assertEqual(case == "match", (root_id, "child.bin") in candidates)

        self.assertEqual(
            {
                "match": "match", "missing": "missing", "type": "type",
                "collision": "collision", "not_staging": "not_staging",
                "sidecar": "sidecar", "size": "size", "mtime": "mtime",
            },
            reasons,
        )

    def test_finalizable_staging_leaf_reason_uses_exact_pair_and_skips_nonleaf_subjects(self):
        remote_a = SystemFile("release", 10, True)
        remote_a.path_pair_id = "pair-a"
        remote_a.add_child(SystemFile("child.bin", 10, False, mtime_ns=2_000_000_000))
        local_a = SystemFile("release", 10, True, is_staging=True)
        local_a.path_pair_id = "pair-a"
        local_a.add_child(SystemFile("child.bin", 10, False, is_staging=True, mtime_ns=2_500_000_000))
        remote_b = SystemFile("release", 10, True)
        remote_b.path_pair_id = "pair-b"
        remote_b.add_child(SystemFile("child.bin", 10, False, mtime_ns=2_000_000_000))
        self.model_builder.set_remote_files([remote_a, remote_b])
        self.model_builder.set_local_files([local_a])
        root_a = ModelFile.build_file_id("release", "pair-a")
        root_b = ModelFile.build_file_id("release", "pair-b")

        self.assertEqual("match", self.model_builder.get_finalizable_staging_leaf_candidate_reason(
            root_a, "child.bin",
        ))
        self.assertEqual("missing", self.model_builder.get_finalizable_staging_leaf_candidate_reason(
            root_b, "child.bin",
        ))
        self.assertIsNone(self.model_builder.get_finalizable_staging_leaf_candidate_reason(
            root_a, "",
        ))
        self.assertIsNone(self.model_builder.get_finalizable_staging_leaf_candidate_reason(
            root_a, "child.bin/nested.bin",
        ))

    def test_nested_download_marker_does_not_promote_staging_child_before_final_publication(self):
        remote_root = SystemFile("release", 16, True)
        remote_root.path_pair_id = "default"
        remote_nested = SystemFile("nested", 16, True)
        remote_child = SystemFile("complete.bin", 8, False, mtime_ns=1_000_000_000)
        remote_sibling = SystemFile("sibling.bin", 8, False, mtime_ns=1_000_000_000)
        remote_nested.add_child(remote_child)
        remote_nested.add_child(remote_sibling)
        remote_root.add_child(remote_nested)

        staging_root = SystemFile("release", 16, True, is_staging=True)
        staging_root.path_pair_id = "default"
        staging_nested = SystemFile("nested", 16, True, is_staging=True)
        staging_child = SystemFile(
            "complete.bin", 8, False, is_staging=True, mtime_ns=1_000_000_000,
        )
        staging_sibling = SystemFile(
            "sibling.bin", 8, False, is_staging=True, mtime_ns=1_000_000_000,
        )
        local_only_directory = SystemFile("local-only", 1, True)
        local_only_directory.add_child(SystemFile("child.bin", 1, False))
        staging_nested.add_child(staging_child)
        staging_nested.add_child(staging_sibling)
        staging_root.add_child(staging_nested)
        staging_root.add_child(local_only_directory)

        child_id = ModelFile.build_file_id(os.path.join("release", "nested", "complete.bin"), "default")
        parent_id = ModelFile.build_file_id(os.path.join("release", "nested"), "default")
        sibling_id = ModelFile.build_file_id(os.path.join("release", "nested", "sibling.bin"), "default")
        local_only_id = ModelFile.build_file_id(os.path.join("release", "local-only", "child.bin"), "default")
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_downloaded_files({child_id, local_only_id})
        self.model_builder.set_final_move_succeeded_files(set())

        def find_by_id(model_file, file_id):
            if model_file.file_id == file_id:
                return model_file
            for child in model_file.iter_children():
                found = find_by_id(child, file_id)
                if found is not None:
                    return found
            return None

        root_id = ModelFile.build_file_id("release", "default")
        absent_model = self.model_builder.build_model()
        absent_root = absent_model.get_file(root_id)
        absent_child = find_by_id(absent_root, child_id)
        self.assertEqual(ModelFile.State.DEFAULT, absent_child.state)
        self.assertFalse(absent_child.local_present)
        self.assertFalse(absent_child.final_move_succeeded)
        self.assertEqual(ModelFile.State.DEFAULT, find_by_id(absent_root, parent_id).state)
        self.assertEqual(ModelFile.State.DEFAULT, find_by_id(absent_root, sibling_id).state)
        self.assertIsNone(find_by_id(absent_root, local_only_id))

        self.model_builder.set_local_files([staging_root])
        staged_model = self.model_builder.build_model()
        staged_root = staged_model.get_file(root_id)
        staged_child = find_by_id(staged_root, child_id)
        self.assertEqual(ModelFile.State.DEFAULT, find_by_id(staged_root, parent_id).state)
        self.assertEqual(ModelFile.State.DEFAULT, staged_child.state)
        self.assertEqual(ModelFile.State.DEFAULT, find_by_id(staged_root, sibling_id).state)
        self.assertEqual(ModelFile.State.DOWNLOADED, find_by_id(staged_root, local_only_id).state)
        self.assertEqual(
            ((root_id, "nested/complete.bin"), (root_id, "nested/sibling.bin")),
            self.model_builder.get_finalizable_staging_leaf_candidates(),
        )

        self.model_builder.set_downloaded_files({child_id})
        self.model_builder.set_final_move_succeeded_files({child_id})
        final_move_child = find_by_id(self.model_builder.build_model().get_file(root_id), child_id)
        self.assertEqual(ModelFile.State.DOWNLOADED, final_move_child.state)
        self.model_builder.set_final_move_succeeded_files(set())

        undersized_root = SystemFile("release", 12, True)
        undersized_root.path_pair_id = "default"
        undersized_nested = SystemFile("nested", 12, True)
        undersized_nested.add_child(SystemFile("complete.bin", 4, False, mtime_ns=1_000_000_000))
        undersized_root.add_child(undersized_nested)
        self.model_builder.set_local_files([undersized_root])
        undersized_model = self.model_builder.build_model()
        undersized_child = find_by_id(undersized_model.get_file(root_id), child_id)
        self.assertTrue(undersized_child.local_present)
        self.assertFalse(undersized_child.final_move_succeeded)
        self.assertEqual(ModelFile.State.DEFAULT, undersized_child.state)

        self.model_builder.set_local_files([staging_root])
        queued = LftpJobStatus(
            1, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.QUEUED, "release", "",
        )
        queued.path_pair_id = "default"
        self.model_builder.set_lftp_statuses([queued])
        queued_child = find_by_id(self.model_builder.build_model().get_file(root_id), child_id)
        self.assertEqual(ModelFile.State.QUEUED, queued_child.state)
        self.assertEqual(
            ((root_id, "nested/complete.bin"), (root_id, "nested/sibling.bin")),
            self.model_builder.get_finalizable_staging_leaf_candidates(),
        )

        published_root = SystemFile("release", 16, True)
        published_root.path_pair_id = "default"
        published_nested = SystemFile("nested", 16, True)
        published_nested.add_child(SystemFile("complete.bin", 8, False, mtime_ns=1_000_000_000))
        published_nested.add_child(staging_sibling)
        published_root.add_child(published_nested)
        self.model_builder.set_lftp_statuses([])
        self.model_builder.set_local_files([published_root])
        published_child = find_by_id(self.model_builder.build_model().get_file(root_id), child_id)
        self.assertEqual(ModelFile.State.DOWNLOADED, published_child.state)

    def test_parser_positive_zero_percent_is_not_a_model_reset_signal(self):
        status = LftpJobStatusParser().parse(
            "jobs -v\n"
            "[0] queue (sftp://user@example.invalid)\n"
            "sftp://user@example.invalid/remote\n"
            "Now executing: [2] pget -c /remote/sample-file -o /local/staging/\n"
            "[2] pget -c /remote/sample-file -o /local/staging/\n"
            "    sftp://user@example.invalid/remote\n"
            "    `/remote/sample-file', got 1 of 1000 (0%)\n"
        )[0]
        retained = _RecentLiveTransferSnapshot(
            root_file_id="sample-file", size_local=600, percent_local=60,
            speed=10, eta=40, lftp_job_id=2, lftp_job_type="pget",
        )
        current = _TransferState(*status.total_transfer_state)
        self.assertEqual(0, current.percent_local)

        self.assertEqual(
            (_TransferState(600, 1000, 60, current.speed, current.eta), RetainedProgressEviction.NONE),
            coalesce_resumed_progress(
                current, retained, remote_size=1000, job_id=2, job_type="pget", raw_mirror_bytes=None,
            ),
        )
        zero = _TransferState(0, 1000, 0, 0, 0)
        self.assertEqual(
            (zero, RetainedProgressEviction.STOPPED),
            coalesce_resumed_progress(
                zero, retained, remote_size=1000, job_id=2, job_type="pget", raw_mirror_bytes=None,
            ),
        )

    def __enable_trace(self, enabled: bool = True, max_entries: int = 128) -> BreadcrumbTraceCollector:
        self.__trace_enabled = [enabled]
        collector = BreadcrumbTraceCollector(
            lambda: self.__trace_enabled[0],
            max_entries=max_entries,
            policy={"default": "info", "rules": {"model.mixed_root": "off"}},
        )
        self.model_builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
        return collector

    def __enable_mixed_root_trace(
            self, enabled: bool = True, max_entries: int = 128,
    ) -> BreadcrumbTraceCollector:
        self.__trace_enabled = [enabled]
        collector = BreadcrumbTraceCollector(
            lambda: self.__trace_enabled[0],
            max_entries=max_entries,
            policy={"default": "off", "rules": {"model.mixed_root": "info"}},
        )
        self.model_builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
        return collector

    def __enable_local_source_adoption_trace(self, max_entries: int = 16) -> BreadcrumbTraceCollector:
        self.__trace_enabled = [True]
        collector = BreadcrumbTraceCollector(
            lambda: self.__trace_enabled[0],
            max_entries=max_entries,
            policy={"default": "off", "rules": {"scan.root_shape": "info"}},
        )
        self.model_builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
        return collector

    def test_remote_publication_breadcrumb_is_gated_opaque_and_deduplicated(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=2, policy={"default": "off", "rules": {"model.publication": "info"}})
        self.model_builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
        file = ModelFile("private-child.bin", False); file.path_pair_id = "pair-a"; file.remote_present = True
        self.model_builder._ModelBuilder__record_remote_publication_breadcrumb(file.file_id, file, "published", "visible_model")
        self.model_builder._ModelBuilder__record_remote_publication_breadcrumb(file.file_id, file, "published", "visible_model")
        entries = self.__trace_entries(collector, include_root_decisions=True)
        self.assertEqual(1, len(entries)); self.assertNotIn("private-child.bin", str(entries[0]))

    def test_remote_publication_records_drop_and_isolates_pairs(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=8, policy={"default": "off", "rules": {"model.publication": "info"}})
        self.model_builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
        first = ModelFile("same-name.bin", False); first.path_pair_id = "pair-a"
        second = ModelFile("same-name.bin", False); second.path_pair_id = "pair-b"
        self.model_builder._ModelBuilder__record_remote_publication_breadcrumb(first.file_id, first, "published", "visible_model")
        self.model_builder._ModelBuilder__record_remote_publication_breadcrumb(second.file_id, second, "published", "visible_model")
        entries = self.__trace_entries(collector, include_root_decisions=True)
        self.assertEqual(2, len(entries)); self.assertEqual({"dropped"}, {entry["details"]["remote_decision"] for entry in entries})
        self.assertEqual(2, len({entry["corr_id"] for entry in entries}))

    def test_remote_publication_respects_bounded_retention(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=1, policy={"default": "off", "rules": {"model.publication": "info"}})
        self.model_builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
        for name in ("first.bin", "second.bin"):
            model_file = ModelFile(name, False); model_file.path_pair_id = "pair-a"
            self.model_builder._ModelBuilder__record_remote_publication_breadcrumb(
                model_file.file_id, model_file, "published", "visible_model",
            )

        snapshot = collector.snapshot()
        self.assertEqual(1, len(snapshot["entries"]))

    def test_remote_publication_requires_rule_and_reemits_after_rule_reenable(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=8, policy={"default": "info"})
        self.model_builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
        model_file = ModelFile("sample.bin", False); model_file.path_pair_id = "pair-a"; model_file.remote_present = True
        recorder = self.model_builder._ModelBuilder__record_remote_publication_breadcrumb
        recorder(model_file.file_id, model_file, "published", "visible_model")
        self.assertEqual([], self.__trace_entries(collector, include_root_decisions=True))
        collector.apply_policy({"default": "off", "rules": {"model.publication": "info"}}); recorder(model_file.file_id, model_file, "published", "visible_model")
        self.assertEqual(1, len(self.__trace_entries(collector, include_root_decisions=True)))
        collector.apply_policy({"default": "off"}); self.assertFalse(self.model_builder._ModelBuilder__is_model_publication_trace_enabled())
        collector.apply_policy({"default": "off", "rules": {"model.publication": "info"}}); recorder(model_file.file_id, model_file, "published", "visible_model")
        self.assertEqual(2, len(self.__trace_entries(collector, include_root_decisions=True)))

    def test_remote_publication_reemits_after_emitter_replacement(self):
        first_collector = BreadcrumbTraceCollector(lambda: True, policy={"default": "off", "rules": {"model.publication": "info"}})
        model_file = ModelFile("sample.bin", False); model_file.path_pair_id = "pair-a"; model_file.remote_present = True
        self.model_builder.set_stop_resume_trace_breadcrumb(first_collector.create_emitter())
        recorder = self.model_builder._ModelBuilder__record_remote_publication_breadcrumb
        recorder(model_file.file_id, model_file, "published", "visible_model")
        self.assertEqual(1, len(self.__trace_entries(first_collector, include_root_decisions=True)))

        second_collector = BreadcrumbTraceCollector(lambda: True, policy={"default": "off", "rules": {"model.publication": "info"}})
        self.model_builder.set_stop_resume_trace_breadcrumb(second_collector.create_emitter())
        recorder(model_file.file_id, model_file, "published", "visible_model")
        self.assertEqual(1, len(self.__trace_entries(second_collector, include_root_decisions=True)))

    def test_remote_publication_disabled_build_skips_per_node_trace_calls(self):
        collector = BreadcrumbTraceCollector(lambda: True, policy={"default": "info"})
        self.model_builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
        remote = SystemFile("sample.bin", 7); remote.path_pair_id = "pair-a"
        self.model_builder.set_remote_files([remote])

        recorder_path = "controller.model_builder.ModelBuilder._ModelBuilder__record_remote_publication_breadcrumb"
        with patch(recorder_path, autospec=True) as recorder:
            self.model_builder.build_model()

        recorder.assert_not_called()

    def test_remote_publication_records_only_final_visible_model_nodes(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=8, policy={"default": "off", "rules": {"model.publication": "info"}})
        self.model_builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
        remote = SystemFile("sample.bin", 7); remote.path_pair_id = "pair-a"; self.model_builder.set_remote_files([remote])
        self.model_builder.build_model()
        entries = self.__trace_entries(collector, include_root_decisions=True)
        self.assertEqual(1, len(entries)); self.assertEqual("visible_model", entries[0]["details"]["reason"])

    def test_remote_publication_records_one_entry_for_nested_visible_model_root(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=8, policy={"default": "off", "rules": {"model.publication": "info"}})
        self.model_builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
        root = ModelFile("sample-directory", True); root.path_pair_id = "pair-a"; root.remote_present = True
        nested = ModelFile("nested", True); nested.path_pair_id = "pair-a"; nested.remote_present = True
        nested.add_child(ModelFile("sample.bin", False))
        root.add_child(nested)

        self.model_builder._ModelBuilder__record_published_model_tree(root)

        entries = self.__trace_entries(collector, include_root_decisions=True)
        self.assertEqual(1, len(entries))
        self.assertEqual("visible_model", entries[0]["details"]["reason"])
        self.assertEqual("present", entries[0]["details"]["remote"])

    def test_remote_publication_marks_remote_empty_tree_as_suppressed(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=8, policy={"default": "off", "rules": {"model.publication": "info"}})
        self.model_builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
        remote = SystemFile("empty", 0, True); remote.path_pair_id = "pair-a"; self.model_builder.set_remote_files([remote])
        model = self.model_builder.build_model()
        self.assertEqual(set(), model.get_file_ids())
        entries = self.__trace_entries(collector, include_root_decisions=True)
        self.assertEqual(1, len(entries)); self.assertEqual("suppressed", entries[0]["details"]["result"])
        self.assertEqual("suppressed", entries[0]["details"]["remote_decision"])

    @staticmethod
    def __trace_entries(
            collector: BreadcrumbTraceCollector,
            include_root_decisions: bool = False,
    ) -> list[dict[str, object]]:
        # Breadcrumb emitters use a multiprocessing.Queue so worker processes
        # never block model work. Give its feeder a bounded moment to publish a
        # same-cycle burst before asserting the complete retained window.
        time.sleep(0.05)
        entries = collector.snapshot()["entries"]
        if include_root_decisions:
            return entries
        return [entry for entry in entries if entry["message"] != "root_default_decision"]

    def __assert_no_exact_count_fields(self, value: object) -> None:
        if isinstance(value, dict):
            for key, child in value.items():
                self.assertFalse(str(key).endswith("_count"), key)
                self.__assert_no_exact_count_fields(child)
        elif isinstance(value, (list, tuple)):
            for child in value:
                self.__assert_no_exact_count_fields(child)
        elif isinstance(value, str):
            self.assertNotIn(value, {"none", "one", "few", "many"})

    def __assert_generic_lifecycle_trace_is_private(
            self, entries: list[dict[str, object]], subject_file_id: str,
    ) -> None:
        generic_entries = [
            entry for entry in entries
            if entry["message"] in {
                "persist_authority_before", "persist_authority_after",
                "model_candidate", "model_live_publication",
            }
        ]
        for entry in generic_entries:
            self.assertIsNone(entry["file_id"])
            self.assertIsNone(entry["path_pair_id"])
            self.assertIsNone(entry["path_pair_name"])
            self.assertTrue(entry["corr_id"])
            self.assertNotIn(subject_file_id, str(entry))

    def __set_transfer_sources(self, file_name: str, path_pair_id: str, local_size: int = 650) -> str:
        remote_file = SystemFile(file_name, 1000, False)
        remote_file.path_pair_id = path_pair_id
        local_file = SystemFile(file_name, local_size, False)
        local_file.path_pair_id = path_pair_id
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        return ModelFile.build_file_id(file_name, path_pair_id)

    def __set_mixed_directory_sources(self) -> None:
        remote_root = SystemFile("sample-directory", 40, True)
        remote_root.add_child(SystemFile("remote.bin", 40, False))
        local_root = SystemFile("sample-directory", 60, True)
        local_root.add_child(SystemFile("local.bin", 60, False))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

    def __set_mixed_directory_active_transfer(self, size_local: int = 10) -> None:
        active_root = SystemFile("sample-directory", size_local, True, is_staging=True)
        active_root.add_child(SystemFile("remote.bin", size_local, False, is_staging=True))
        self.model_builder.set_active_files([active_root])

    def __set_mixed_directory_staging_scan(
            self, size_local: int = 10, child_name: str = "remote.bin",
            sidecar_ready: bool = True,
    ) -> None:
        local_root = SystemFile("sample-directory", 60 + size_local, True)
        local_root.add_child(SystemFile("local.bin", 60, False))
        staged_leaf = SystemFile(child_name, size_local, False, is_staging=True)
        staged_leaf.status_sidecar_ready = sidecar_ready
        local_root.add_child(staged_leaf)
        self.model_builder.set_local_files([local_root])

    @staticmethod
    def __mixed_directory_status(size_local: int = 10, job_id: int = 1) -> LftpJobStatus:
        status = LftpJobStatus(
            job_id, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING,
            "sample-directory", "",
        )
        status.total_transfer_state = LftpJobStatus.TransferState(
            size_local, 40, 25, 1, 30,
        )
        return status

    def test_progressive_root_build_does_not_walk_or_replace_retained_roots(self):
        pair_a = SystemFile("a.bin", 10, False)
        pair_a.path_pair_id = "pair-a"
        pair_b = SystemFile("b.bin", 20, False)
        pair_b.path_pair_id = "pair-b"
        self.model_builder.set_remote_files([pair_a, pair_b])
        self.model_builder.set_downloaded_files(set())
        retained_model = self.model_builder.build_model()

        changed_a = SystemFile("a.bin", 11, False)
        changed_a.path_pair_id = "pair-a"
        delta_model = self.model_builder.build_progressive_roots(
            [], [changed_a], {"pair-a"},
        )

        self.assertEqual({ModelFile.build_file_id("a.bin", "pair-a")}, delta_model.get_file_ids())
        self.assertEqual(11, delta_model.get_file(ModelFile.build_file_id("a.bin", "pair-a")).remote_size)
        self.assertIs(retained_model, self.model_builder.build_model())
        self.assertEqual(
            {
                ModelFile.build_file_id("a.bin", "pair-a"),
                ModelFile.build_file_id("b.bin", "pair-b"),
            },
            retained_model.get_file_ids(),
        )

    def test_progressive_root_trace_reports_unmatched_staging_after_presentation_coverage(self):
        remote_root = SystemFile("sample-directory", 10, True)
        remote_root.add_child(SystemFile("remote.bin", 10, False))
        local_root = SystemFile("sample-directory", 15, True)
        local_root.add_child(SystemFile("remote.bin", 10, False))
        local_root.add_child(SystemFile("staging-extra.bin", 5, False, is_staging=True))
        collector = self.__enable_trace()

        self.model_builder.build_progressive_roots([local_root], [remote_root], set())

        entries = [
            entry for entry in self.__trace_entries(collector, include_root_decisions=True)
            if entry["message"] == "root_default_decision"
        ]
        self.assertEqual(1, len(entries))
        details = entries[0]["details"]
        self.assertTrue(details["coverage"]["presentation"])
        self.assertFalse(details["coverage"]["effective_tree_proof"])
        self.assertEqual("unmatched_staging", details["reason"])

    def test_scoped_candidate_refreshes_all_downloaded_timestamp_overlay_roots(self):
        """Persisted timestamp sync cannot retain a root rendered before the sync."""
        first = SystemFile("first.bin", 10, False)
        first.path_pair_id = "pair-a"
        second = SystemFile("second.bin", 20, False)
        second.path_pair_id = "pair-b"
        first_id = ModelFile.build_file_id("first.bin", "pair-a")
        second_id = ModelFile.build_file_id("second.bin", "pair-b")
        self.model_builder.set_remote_files([first, second])
        self.model_builder.set_downloaded_files({first_id, second_id})
        live_model = self.model_builder.build_model()
        self.assertIsNone(live_model.get_file(first_id).downloaded_timestamp)
        self.assertIsNone(live_model.get_file(second_id).downloaded_timestamp)

        # Startup learns exact persisted timestamps only after the baseline
        # roots exist. The bounded renderer selects pair A, as an active
        # transfer/lifecycle tick can do, but pair B must not retain its old
        # timestamp overlay.
        self.model_builder.set_downloaded_timestamps({first_id: 1760000010.0, second_id: 1760000020.0})
        partial = self.model_builder.build_active_transfer_roots({first_id})
        with self.assertRaises(ModelError):
            Model.compose_candidate(
                live_model, {first_id}, partial.model.iter_files(), live_model.tree_file_count,
                partial.model.downloaded_timestamp_overlay_generation,
            )

        # The existing full-build fallback renders every persisted overlay
        # member, preserving the inactive pair without adding a cross-pair
        # delta mechanism.
        rebuilt_model = self.model_builder.build_model()
        self.assertEqual(1760000010.0, rebuilt_model.get_file(first_id).downloaded_timestamp.timestamp())
        self.assertEqual(1760000020.0, rebuilt_model.get_file(second_id).downloaded_timestamp.timestamp())
        self.assertIs(rebuilt_model, self.model_builder.build_model())

    def test_active_transfer_root_build_reports_bounded_setup_timing_without_changing_result(self):
        remote = SystemFile("active.bin", 10, False)
        remote.path_pair_id = "pair-a"
        file_id = ModelFile.build_file_id("active.bin", "pair-a")
        self.model_builder.set_remote_files([remote])
        timings = []
        partial = self.model_builder.build_active_transfer_roots(
            {file_id}, lambda phase, elapsed_ms: timings.append((phase, elapsed_ms)),
        )
        self.assertEqual({file_id}, partial.model.get_file_ids())
        self.assertEqual(
            ["selected_pair", "global_copy", "partial_build"],
            [phase for phase, _ in timings],
        )
        self.assertTrue(all(type(elapsed_ms) is int and elapsed_ms >= 0 for _, elapsed_ms in timings))

    def test_authoritative_pair_build_replaces_only_completed_pair_and_adopts_after_publication(self):
        first = SystemFile("old.bin", 10, False)
        first.path_pair_id = "pair-a"
        untouched = SystemFile("idle.bin", 20, False)
        untouched.path_pair_id = "pair-b"
        self.model_builder.set_remote_files([first, untouched])
        live_model = self.model_builder.build_model()
        untouched_before = live_model.get_file(ModelFile.build_file_id("idle.bin", "pair-b"))

        replacement = SystemFile("new.bin", 30, False)
        replacement.path_pair_id = "pair-a"
        pair_build = self.model_builder.build_authoritative_pair_roots(
            "pair-a", [], [replacement], set(),
        )

        self.assertIsNotNone(pair_build)
        assert pair_build is not None
        self.assertTrue(self.model_builder.authorize_authoritative_pair_delta(
            lambda file_id: file_id in live_model.get_file_ids(), pair_build,
        ))
        self.model_builder._ModelBuilder__active_transfer_delta_selector_failure = "unknown_root"
        live_model.remove_file(ModelFile.build_file_id("old.bin", "pair-a"))
        live_model.add_file(pair_build.model.get_file(ModelFile.build_file_id("new.bin", "pair-a")))
        self.model_builder.adopt_authoritative_pair_delta(live_model, pair_build)

        self.assertEqual(
            {ModelFile.build_file_id("new.bin", "pair-a"), ModelFile.build_file_id("idle.bin", "pair-b")},
            live_model.get_file_ids(),
        )
        self.assertIs(untouched_before, live_model.get_file(ModelFile.build_file_id("idle.bin", "pair-b")))
        self.assertEqual(
            {ModelFile.build_file_id("new.bin", "pair-a")},
            set(self.model_builder._ModelBuilder__remote_files_by_pair["pair-a"]),
        )
        self.assertEqual(
            {ModelFile.build_file_id("idle.bin", "pair-b")},
            set(self.model_builder._ModelBuilder__remote_files_by_pair["pair-b"]),
        )
        self.assertFalse(self.model_builder.has_changes())
        self.assertIsNone(self.model_builder.active_transfer_delta_diagnostics()["selector_failure"])

    def test_authoritative_pair_build_adopts_cross_pair_duplicate_basename(self):
        diagnostics = PerformanceDiagnosticsCollector(lambda: True)
        self.model_builder.set_performance_diagnostics(diagnostics)
        first = SystemFile("shared.bin", 10, False)
        first.path_pair_id = "pair-a"
        second = SystemFile("shared.bin", 20, False)
        second.path_pair_id = "pair-b"
        self.model_builder.set_remote_files([first, second])
        live_model = self.model_builder.build_model()
        second_id = ModelFile.build_file_id("shared.bin", "pair-b")
        untouched_before = live_model.get_file(second_id)

        replacement = SystemFile("shared.bin", 30, False)
        replacement.path_pair_id = "pair-a"

        pair_build = self.model_builder.build_authoritative_pair_roots(
            "pair-a", [], [replacement], set(),
        )
        self.assertIsNotNone(pair_build)
        assert pair_build is not None
        self.assertTrue(self.model_builder.authorize_authoritative_pair_delta(
            lambda file_id: file_id in live_model.get_file_ids(), pair_build,
        ))
        first_id = ModelFile.build_file_id("shared.bin", "pair-a")
        live_model.update_file(pair_build.model.get_file(first_id))
        self.model_builder.adopt_authoritative_pair_delta(live_model, pair_build)

        self.assertEqual(30, live_model.get_file(first_id).remote_size)
        self.assertIs(untouched_before, live_model.get_file(second_id))
        self.assertFalse(self.model_builder.has_changes())

    def test_authoritative_pair_proof_visits_each_selected_local_root_once(self):
        builder = ModelBuilder()
        builder.set_local_root_paths({"pair-a": "/local-a", "pair-b": "/local-b"})

        def local_root(name, scope, size):
            root = SystemFile(name, size, False)
            root.path_pair_id = scope
            return root

        selected = [local_root(f"root-{index}", "pair-a", 10) for index in range(8)]
        peer = local_root("root-0", "pair-b", 20)
        incoming = [local_root(root.name, "pair-a", 11) for root in selected]
        builder.set_local_files([*selected, peer])
        live_model = builder.build_model()
        peer_id = ModelFile.build_file_id(peer.name, "pair-b")
        peer_before = live_model.get_file(peer_id)
        local_root_key = builder._ModelBuilder__local_root_name_key

        with patch.object(builder, "_ModelBuilder__local_root_name_key", wraps=local_root_key) as visits:
            pair_build = builder.build_authoritative_pair_roots(
                "pair-a", incoming, [], set(), defer_render=True,
            )
            prepare_visits = visits.call_count
        self.assertIsNotNone(pair_build)
        assert pair_build is not None
        builder.render_authoritative_pair_if_current(pair_build)
        with patch.object(builder, "_ModelBuilder__local_root_name_key", wraps=local_root_key) as visits:
            self.assertTrue(builder.authorize_authoritative_pair_delta(live_model.has_root_file, pair_build))
            authorize_visits = visits.call_count

        for candidate in incoming:
            file_id = ModelFile.build_file_id(candidate.name, "pair-a")
            live_model.update_file(pair_build.model.get_file(file_id))
        builder.adopt_authoritative_pair_delta(live_model, pair_build)
        self.assertIs(peer_before, live_model.get_file(peer_id))
        self.assertLessEqual(prepare_visits, len(selected) + len(incoming))
        self.assertLessEqual(authorize_visits, len(selected) + len(incoming))

    def test_authoritative_pair_build_falls_back_for_cross_pair_local_root_arbitration(self):
        for other_is_managed in (True, False):
            with self.subTest(other_is_managed=other_is_managed):
                builder = ModelBuilder()
                builder.set_local_root_paths({
                    "pair-a": "/shared-local-root",
                    "pair-b": "/shared-local-root/.",
                })
                selected = SystemFile("shared.bin", 10, False)
                selected.path_pair_id = "pair-a"
                other_local = SystemFile("shared.bin", 20, False)
                other_local.path_pair_id = "pair-b"
                builder.set_local_files([selected, other_local])
                other_remote = SystemFile("shared.bin", 20, False)
                other_remote.path_pair_id = "pair-b"
                builder.set_remote_files([other_remote] if other_is_managed else [])

                before = builder.build_model()
                other_id = ModelFile.build_file_id("shared.bin", "pair-b")
                self.assertEqual({other_id}, before.get_file_ids())
                replacement = SystemFile("shared.bin", 11, False)
                replacement.path_pair_id = "pair-a"

                # A pair candidate would reuse pair-b's live root and skip
                # the global local-root winner/visibility arbitration.
                self.assertIsNone(builder.build_authoritative_pair_roots(
                    "pair-a", [replacement], [], set(),
                ))

                # The normal global rebuild preserves the one visible winner.
                builder.set_local_files([replacement, other_local])
                self.assertEqual({other_id}, builder.build_model().get_file_ids())

    def test_authoritative_pair_build_attributes_bare_extracted_marker_without_rejecting_safe_pair(self):
        diagnostics = PerformanceDiagnosticsCollector(lambda: True)
        self.model_builder.set_performance_diagnostics(diagnostics)
        selected = SystemFile("shared.bin", 10, False)
        selected.path_pair_id = "pair-a"
        unrelated = SystemFile("shared.bin", 20, False)
        unrelated.path_pair_id = "pair-b"
        self.model_builder.set_remote_files([selected, unrelated])
        self.model_builder.build_model()

        self.assertIsNotNone(self.model_builder.build_authoritative_pair_roots(
            "pair-a", [], [selected], set(),
        ))
        self.assertEqual(
            0,
            diagnostics.snapshot()["counters"][COUNTER_PAIR_SAFETY_REJECT_EXTRACTED_BARE_MARKER],
        )

        self.model_builder.set_extracted_files({"shared.bin"})
        self.assertIsNone(self.model_builder.build_authoritative_pair_roots(
            "pair-a", [], [selected], set(),
        ))
        self.assertEqual(
            1,
            diagnostics.snapshot()["counters"][COUNTER_PAIR_SAFETY_REJECT_EXTRACTED_BARE_MARKER],
        )

    def test_authoritative_pair_build_rejects_cross_pair_status_only_duplicate_basename(self):
        diagnostics = PerformanceDiagnosticsCollector(lambda: True)
        self.model_builder.set_performance_diagnostics(diagnostics)
        selected = SystemFile("release.bin", 10, False)
        selected.path_pair_id = "pair-a"
        self.model_builder.set_remote_files([selected])
        self.model_builder.build_model()
        status = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "release.bin", "",
        )
        status.path_pair_id = "pair-b"
        self.model_builder.set_lftp_statuses([status])

        self.assertIsNone(self.model_builder.build_authoritative_pair_roots(
            "pair-a", [], [selected], set(),
        ))
        self.assertEqual(
            1,
            diagnostics.snapshot()["counters"][COUNTER_PAIR_SAFETY_REJECT_STATUS_ONLY_NAME],
        )

    def test_authoritative_pair_build_rejects_cross_pair_active_only_duplicate_basename(self):
        diagnostics = PerformanceDiagnosticsCollector(lambda: True)
        self.model_builder.set_performance_diagnostics(diagnostics)
        selected = SystemFile("release.bin", 10, False)
        selected.path_pair_id = "pair-a"
        self.model_builder.set_remote_files([selected])
        self.model_builder.build_model()
        active = SystemFile("release.bin", 5, False)
        active.path_pair_id = "pair-b"
        self.model_builder.set_active_files([active])

        self.assertIsNone(self.model_builder.build_authoritative_pair_roots(
            "pair-a", [], [selected], set(),
        ))
        self.assertEqual(
            1,
            diagnostics.snapshot()["counters"][COUNTER_PAIR_SAFETY_REJECT_ACTIVE_ONLY_NAME],
        )

    def test_authoritative_pair_build_retains_selected_recent_transfer_snapshot(self):
        remote = SystemFile("active.bin", 1000, False)
        remote.path_pair_id = "pair-a"
        local = SystemFile("active.bin", 950, False)
        local.path_pair_id = "pair-a"
        self.model_builder.set_remote_files([remote])
        self.model_builder.set_local_files([local])
        self.model_builder.build_model()
        file_id = ModelFile.build_file_id("active.bin", "pair-a")
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[file_id] = _RecentLiveTransferSnapshot(
            root_file_id=file_id, size_local=975, percent_local=97, speed=1000, eta=5,
        )

        pair_build = self.model_builder.build_authoritative_pair_roots(
            "pair-a", [local], [remote], set(),
        )

        self.assertIsNotNone(pair_build)
        assert pair_build is not None
        rendered = pair_build.model.get_file(file_id)
        self.assertEqual(975, rendered.transferred_size)
        self.assertEqual(97, rendered.download_progress)

    def test_authoritative_pair_coverage_shares_scan_cut_without_presentation_retention(self):
        pair, name = "pair-a", "release"
        file_id = ModelFile.build_file_id(name, pair)
        stamp = 1_700_000_000_000_000_000
        for mode in ("split", "retained", "counterless", "transient"):
            with self.subTest(mode=mode):
                remote = SystemFile(name, 20, True, mtime_ns=stamp + 2_000_000_000)
                local = SystemFile(name, 20, True, mtime_ns=stamp)
                active = SystemFile(name, 10 if mode == "split" else 0, True, is_staging=True)
                for root in (remote, local, active):
                    root.path_pair_id = pair
                for leaf in ("final.bin", "payload.bin"):
                    remote.add_child(SystemFile(leaf, 10, mtime_ns=stamp))
                    local.add_child(SystemFile(
                        leaf, 10, is_staging=mode == "split" and leaf == "payload.bin", mtime_ns=stamp,
                    ))
                if mode == "split":
                    active.add_child(SystemFile("payload.bin", 10, is_staging=True, mtime_ns=stamp))
                builder = ModelBuilder()
                scheduled_local = [] if mode == "transient" else [local]
                builder.set_local_files(scheduled_local)
                builder.set_remote_files([remote])
                if mode == "transient":
                    builder.set_transient_final_sources({file_id: local})
                else:
                    builder.set_active_files([active])
                if mode == "counterless":
                    status = LftpJobStatus(7, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, name, "")
                    status.path_pair_id = pair
                    builder.set_lftp_statuses([status])
                full = builder.build_model().get_file(file_id)
                self.assertTrue(full.complete_local_coverage)
                self.assertEqual(mode == "split", builder.has_complete_local_coverage(file_id))
                candidate = builder.build_authoritative_pair_roots(
                    pair, scheduled_local, [remote], set(), defer_render=True,
                )
                self.assertIsNotNone(candidate)
                assert candidate is not None
                with patch("controller.model_builder.merge_split_local_tree", wraps=merge_split_local_tree) as visits:
                    builder.render_authoritative_pair_if_current(candidate)
                self.assertEqual(mode == "split", file_id in candidate.complete_local_coverage_file_ids)
                self.assertEqual(
                    SerializeModel._SerializeModel__model_file_to_json_dict(full),
                    SerializeModel._SerializeModel__model_file_to_json_dict(candidate.model.get_file(file_id)),
                )
                self.assertEqual(int(mode == "split"), sum(call.args[0] is local for call in visits.call_args_list))

    def test_authoritative_pair_adoption_preserves_later_invalidation(self):
        old = SystemFile("old.bin", 10, False)
        old.path_pair_id = "pair-a"
        self.model_builder.set_remote_files([old])
        live_model = self.model_builder.build_model()
        replacement = SystemFile("new.bin", 20, False)
        replacement.path_pair_id = "pair-a"
        pair_build = self.model_builder.build_authoritative_pair_roots(
            "pair-a", [], [replacement], set(),
        )
        assert pair_build is not None
        live_model.remove_file(ModelFile.build_file_id("old.bin", "pair-a"))
        live_model.add_file(pair_build.model.get_file(ModelFile.build_file_id("new.bin", "pair-a")))
        self.model_builder.set_downloaded_files({ModelFile.build_file_id("later.bin", "pair-a")})

        self.model_builder.adopt_authoritative_pair_delta(live_model, pair_build)

        self.assertTrue(self.model_builder.has_changes())
        self.assertTrue(self.model_builder._ModelBuilder__pending_invalidation_tokens)

    def test_authoritative_pair_build_reports_staged_terminalizable_collision(self):
        old = SystemFile("old.bin", 1, False)
        old.path_pair_id = "pair-a"
        self.model_builder.set_local_files([old])
        self.model_builder.set_remote_files([old])
        self.model_builder.build_model()
        remote = SystemFile("release", 10, True)
        remote.path_pair_id = "pair-a"
        remote.add_child(SystemFile("entry.bin", 10, False))
        local = SystemFile("release", 10, True)
        local.path_pair_id = "pair-a"
        collision = SystemFile("entry.bin", 10, False, is_staging=True)
        collision.has_staging_collision = True
        local.add_child(collision)

        pair_build = self.model_builder.build_authoritative_pair_roots(
            "pair-a", [local], [remote], set(),
        )

        self.assertIsNotNone(pair_build)
        assert pair_build is not None
        release_id = ModelFile.build_file_id("release", "pair-a")
        self.assertEqual({release_id: True}, pair_build.staging_collision_coverage)
        self.assertEqual({release_id}, pair_build.terminalizable_staging_collision_file_ids)

    def test_authoritative_pair_auth_rejection_commits_sources_and_requires_full_rebuild(self):
        old = SystemFile("old.bin", 10, False)
        old.path_pair_id = "pair-a"
        self.model_builder.set_remote_files([old])
        live_model = self.model_builder.build_model()
        replacement = SystemFile("new.bin", 20, False)
        replacement.path_pair_id = "pair-a"
        pair_build = self.model_builder.build_authoritative_pair_roots(
            "pair-a", [], [replacement], set(),
        )

        self.assertIsNotNone(pair_build)
        assert pair_build is not None
        self.model_builder.set_downloaded_files(set())
        self.assertFalse(self.model_builder.authorize_authoritative_pair_delta(
            lambda file_id: file_id in live_model.get_file_ids(), pair_build,
        ))
        self.assertTrue(self.model_builder.commit_authoritative_pair_sources_for_full_rebuild(pair_build))

        self.assertEqual(
            {ModelFile.build_file_id("new.bin", "pair-a")},
            set(self.model_builder._ModelBuilder__remote_files_by_pair["pair-a"]),
        )
        self.assertTrue(self.model_builder.has_changes())

    def test_authoritative_pair_fallback_refuses_changed_local_or_remote_source_base(self):
        for changed_side in ("local", "remote"):
            with self.subTest(changed_side=changed_side):
                builder = ModelBuilder()
                old_local = SystemFile("old-local.bin", 10, False)
                old_local.path_pair_id = "pair-a"
                old_remote = SystemFile("old-remote.bin", 20, False)
                old_remote.path_pair_id = "pair-a"
                builder.set_local_files([old_local])
                builder.set_remote_files([old_remote])
                builder.build_model()

                staged_local = SystemFile("staged-local.bin", 30, False)
                staged_local.path_pair_id = "pair-a"
                staged_remote = SystemFile("staged-remote.bin", 40, False)
                staged_remote.path_pair_id = "pair-a"
                pair_build = builder.build_authoritative_pair_roots(
                    "pair-a", [staged_local], [staged_remote], set(),
                )
                self.assertIsNotNone(pair_build)
                assert pair_build is not None

                changed = SystemFile("current-" + changed_side + ".bin", 50, False)
                changed.path_pair_id = "pair-a"
                if changed_side == "local":
                    builder.set_local_files([changed])
                else:
                    builder.set_remote_files([changed])

                current_local = dict(builder._ModelBuilder__local_files_by_pair["pair-a"])
                current_remote = dict(builder._ModelBuilder__remote_files_by_pair["pair-a"])
                self.assertFalse(builder.commit_authoritative_pair_sources_for_full_rebuild(pair_build))
                self.assertEqual(
                    set(current_local), set(builder._ModelBuilder__local_files_by_pair["pair-a"]),
                )
                self.assertEqual(
                    set(current_remote), set(builder._ModelBuilder__remote_files_by_pair["pair-a"]),
                )
                for file_id, source in current_local.items():
                    self.assertIs(source, builder._ModelBuilder__local_files_by_pair["pair-a"][file_id])
                for file_id, source in current_remote.items():
                    self.assertIs(source, builder._ModelBuilder__remote_files_by_pair["pair-a"][file_id])
                self.assertTrue(builder.has_changes())

    def test_authoritative_pair_fallback_refuses_nested_delete_after_authorization(self):
        local_root = SystemFile("release", 20, True)
        local_root.path_pair_id = "pair-a"
        local_root.add_child(SystemFile("deleted.bin", 10, False))
        local_root.add_child(SystemFile("keep.bin", 10, False))
        remote_root = SystemFile("release", 20, True)
        remote_root.path_pair_id = "pair-a"
        remote_root.add_child(SystemFile("deleted.bin", 10, False))
        remote_root.add_child(SystemFile("keep.bin", 10, False))
        builder = ModelBuilder()
        builder.set_local_files([local_root])
        builder.set_remote_files([remote_root])
        live = builder.build_model()
        root_id = ModelFile.build_file_id("release", "pair-a")
        deleted_id = ModelFile.build_file_id(os.path.join("release", "deleted.bin"), "pair-a")
        staged_local = SystemFile("release", 21, True)
        staged_local.path_pair_id = "pair-a"
        staged_local.add_child(SystemFile("deleted.bin", 10, False))
        staged_local.add_child(SystemFile("keep.bin", 11, False))
        staged_remote = SystemFile("release", 21, True)
        staged_remote.path_pair_id = "pair-a"
        staged_remote.add_child(SystemFile("deleted.bin", 10, False))
        staged_remote.add_child(SystemFile("keep.bin", 11, False))
        pair_build = builder.build_authoritative_pair_roots(
            "pair-a", [staged_local], [staged_remote], set(),
        )
        self.assertIsNotNone(pair_build)
        assert pair_build is not None
        self.assertTrue(builder.authorize_authoritative_pair_delta(
            lambda file_id: file_id in live.get_file_ids(), pair_build,
        ))

        builder.confirm_local_deletions({deleted_id})
        current_local_root = builder._ModelBuilder__local_files_by_pair["pair-a"][root_id]
        self.assertEqual(
            {"keep.bin"}, {child.name for child in current_local_root.iter_children()},
        )
        self.assertFalse(builder.authorize_authoritative_pair_delta(
            lambda file_id: file_id in live.get_file_ids(), pair_build,
        ))
        self.assertFalse(builder.commit_authoritative_pair_sources_for_full_rebuild(pair_build))

        retained_root = builder._ModelBuilder__local_files_by_pair["pair-a"][root_id]
        self.assertIs(current_local_root, retained_root)
        self.assertEqual({"keep.bin"}, {child.name for child in retained_root.iter_children()})
        self.assertTrue(builder.has_changes())

    def test_active_transfer_delta_builds_only_known_changed_root_and_adopts_live_model(self):
        active = SystemFile("active.bin", 100, False)
        retained = SystemFile("retained.bin", 200, False)
        self.model_builder.set_remote_files([active, retained])
        live_model = self.model_builder.build_model()

        status = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "",
        )
        status.total_transfer_state = LftpJobStatus.TransferState(25, 100, 25, 10, 8)
        self.model_builder.set_lftp_statuses([status])

        self.assertTrue(self.model_builder.has_only_pending_active_transfer_delta())
        self.assertEqual({"active.bin"}, self.model_builder.active_transfer_delta_file_ids(
            live_model.get_file_ids(),
        ))
        partial_build = self.model_builder.build_active_transfer_roots({"active.bin"})
        partial_model = partial_build.model
        self.assertEqual({"active.bin"}, partial_model.get_file_ids())
        old_active = live_model.get_file("active.bin")
        new_active = partial_model.get_file("active.bin")
        live_model.update_file(new_active)
        live_model.set_tree_file_count(
            live_model.tree_file_count + 1 - 1
        )

        self.assertTrue(self.model_builder.authorize_active_transfer_delta(
            live_model.get_file_ids(), {"active.bin"}, partial_build,
        ))
        self.model_builder.adopt_active_transfer_delta(live_model, {"active.bin"}, partial_build)
        self.assertFalse(self.model_builder.has_changes())
        self.assertEqual(25, live_model.get_file("active.bin").transferred_size)
        self.assertEqual(200, live_model.get_file("retained.bin").remote_size)
        self.assertNotEqual(old_active, new_active)

    def test_active_progress_overlay_projects_running_root_without_rebuilding_tree(self):
        active = SystemFile("active.bin", 100, False)
        self.model_builder.set_remote_files([active])
        live_model = self.model_builder.build_model()
        status = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "",
        )
        status.total_transfer_state = LftpJobStatus.TransferState(25, 100, 25, 10, 8)
        self.model_builder.set_lftp_statuses([status])

        self.assertIsNone(self.model_builder.build_active_progress_overlays(live_model.get_file_ids()))
        self.assertEqual("invalidation_scope", self.model_builder.active_progress_overlay_admission_outcome())

    def test_positive_authoritative_local_completion_keeps_terminal_counter_on_rebuild(self):
        remote = SystemFile("complete.bin", 100, False, mtime_ns=1_000_000_000)
        local = SystemFile("complete.bin", 100, False, mtime_ns=1_000_000_000)
        self.model_builder.set_remote_files([remote])
        self.model_builder.set_local_files([local])

        first = self.model_builder.build_model().get_file("complete.bin")
        self.model_builder.request_rebuild()
        second = self.model_builder.build_model().get_file("complete.bin")

        for model_file in (first, second):
            self.assertEqual(ModelFile.State.DOWNLOADED, model_file.state)
            self.assertEqual(100, model_file.transferred_size)
            self.assertEqual(100, model_file.download_progress)
            self.assertIsNone(model_file.downloading_speed)
            self.assertIsNone(model_file.eta)

    def test_positive_staging_completion_keeps_terminal_counter_on_rebuild(self):
        remote = SystemFile("complete.bin", 100, False, mtime_ns=1_000_000_000)
        local = SystemFile("complete.bin", 100, False, is_staging=True, mtime_ns=1_000_000_000)
        self.model_builder.set_remote_files([remote])
        self.model_builder.set_local_files([local])

        first = self.model_builder.build_model().get_file("complete.bin")
        self.model_builder.request_rebuild()
        second = self.model_builder.build_model().get_file("complete.bin")

        for model_file in (first, second):
            self.assertEqual(ModelFile.State.DOWNLOADED, model_file.state)
            self.assertEqual(100, model_file.transferred_size)
            self.assertEqual(100, model_file.download_progress)
            self.assertIsNone(model_file.downloading_speed)
            self.assertIsNone(model_file.eta)

    def test_complete_move_failed_file_keeps_proven_terminal_counter(self):
        remote = SystemFile("complete.bin", 100, False, mtime_ns=1_000_000_000)
        local = SystemFile("complete.bin", 100, False, mtime_ns=1_000_000_000)
        self.model_builder.set_remote_files([remote])
        self.model_builder.set_local_files([local])
        self.model_builder.set_move_failed_files({"complete.bin"})

        model_file = self.model_builder.build_model().get_file("complete.bin")

        # The final-move lifecycle marker changes the state, not the already
        # proven transfer counter.
        self.assertEqual(ModelFile.State.MOVE_FAILED, model_file.state)
        self.assertEqual(100, model_file.transferred_size)
        self.assertEqual(100, model_file.download_progress)
        self.assertIsNone(model_file.downloading_speed)
        self.assertIsNone(model_file.eta)

    def test_collision_move_failed_file_does_not_gain_terminal_counter(self):
        remote = SystemFile("collision.bin", 100, False, mtime_ns=1_000_000_000)
        local = SystemFile("collision.bin", 100, False, is_staging=True, mtime_ns=1_000_000_000)
        local.has_staging_collision = True
        self.model_builder.set_remote_files([remote])
        self.model_builder.set_local_files([local])
        self.model_builder.set_move_failed_files({"collision.bin"})

        model_file = self.model_builder.build_model().get_file("collision.bin")

        # A collision prevents authoritative completion proof; Move Failed
        # must not make the entry look downloaded merely because its raw bytes
        # happen to equal the remote size.
        self.assertEqual(ModelFile.State.MOVE_FAILED, model_file.state)
        self.assertNotEqual(100, model_file.download_progress)

    def test_zero_size_completion_keeps_existing_no_percent_policy(self):
        remote = SystemFile("empty.bin", 0, False, mtime_ns=1_000_000_000)
        local = SystemFile("empty.bin", 0, False, mtime_ns=1_000_000_000)
        self.model_builder.set_remote_files([remote])
        self.model_builder.set_local_files([local])

        model_file = self.model_builder.build_model().get_file("empty.bin")

        self.assertEqual(ModelFile.State.DOWNLOADED, model_file.state)
        self.assertIsNone(model_file.download_progress)

    def test_direct_root_counter_overlay_applies_compatible_persisted_display_floor(self):
        remote = SystemFile("active.bin", 100, False, mtime_ns=1_000_000_000)
        local = SystemFile("active.bin", 5, False, is_staging=True)
        local.status_sidecar_ready = True
        self.model_builder.set_remote_files([remote])
        self.model_builder.set_local_files([local])
        live_model = self.model_builder.build_model()
        status = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "",
        )
        status.total_transfer_state = LftpJobStatus.TransferState(5, 100, 5, 10, 8)
        self.model_builder.set_lftp_statuses([status])
        self.model_builder.set_persisted_display_progress_floors({
            "active.bin": (90, 90, 100, 1, 100),
        })

        overlays = self.model_builder.build_read_only_lftp_root_counter_overlays(
            live_model.get_file_ids(),
        )

        self.assertIsNotNone(overlays)
        assert overlays is not None
        self.assertEqual(90, overlays["active.bin"].transferred_size)
        self.assertEqual(90, overlays["active.bin"].download_progress)

    def test_direct_root_counter_overlay_rejects_mismatched_persisted_display_floor(self):
        remote = SystemFile("active.bin", 100, False, mtime_ns=1_000_000_000)
        local = SystemFile("active.bin", 5, False, is_staging=True)
        local.status_sidecar_ready = True
        self.model_builder.set_remote_files([remote])
        self.model_builder.set_local_files([local])
        live_model = self.model_builder.build_model()
        status = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "",
        )
        status.total_transfer_state = LftpJobStatus.TransferState(5, 100, 5, 10, 8)
        self.model_builder.set_lftp_statuses([status])
        self.model_builder.set_persisted_display_progress_floors({
            "active.bin": (90, 90, 100, 1, 99),
        })

        overlays = self.model_builder.build_read_only_lftp_root_counter_overlays(
            live_model.get_file_ids(),
        )

        self.assertIsNotNone(overlays)
        assert overlays is not None
        self.assertEqual(5, overlays["active.bin"].transferred_size)
        self.assertEqual(5, overlays["active.bin"].download_progress)

    def test_recent_pget_snapshot_promotes_floor_before_next_job_identity(self):
        remote = SystemFile("active.bin", 100, False, mtime_ns=1_000_000_000)
        local = SystemFile("active.bin", 80, False, is_staging=True)
        local.status_sidecar_ready = True
        self.model_builder.set_remote_files([remote])
        self.model_builder.set_local_files([local])
        high = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "")
        high.total_transfer_state = LftpJobStatus.TransferState(80, 100, 80, 10, 8)
        self.model_builder.set_lftp_statuses([high])
        self.assertEqual(80, self.model_builder.build_model().get_file("active.bin").transferred_size)
        self.assertEqual(80, self.model_builder.persisted_display_progress_floors()["active.bin"][0])

        low = LftpJobStatus(2, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "")
        low.total_transfer_state = LftpJobStatus.TransferState(5, 100, 5, 10, 8)
        self.model_builder.set_lftp_statuses([low])

        overlays = self.model_builder.build_read_only_lftp_root_counter_overlays({"active.bin"})
        self.assertIsNotNone(overlays)
        assert overlays is not None
        self.assertEqual(80, overlays["active.bin"].transferred_size)
        self.assertEqual(80, self.model_builder.build_model().get_file("active.bin").transferred_size)

    def test_full_build_prefers_same_job_alias_snapshot_after_unsafe_active_scan(self):
        remote = SystemFile("active.bin", 100, False, mtime_ns=1_000_000_000)
        remote.path_pair_id = "pair-a"
        self.model_builder.set_remote_files([remote])
        status = LftpJobStatus(
            7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "",
        )
        status.path_pair_id = "pair-a"
        status.total_transfer_state = LftpJobStatus.TransferState(50, 100, 50, 10, 8)
        self.model_builder.set_lftp_statuses([status])
        active = SystemFile("active.bin", 50, False, is_staging=True)
        active.path_pair_id = "pair-a"
        active.status_sidecar_ready = True
        self.model_builder.set_active_files([active])
        baseline = self.model_builder.build_model()
        file_id = ModelFile.build_file_id("active.bin", "pair-a")

        # Represent a previously accepted direct projection under the legacy
        # alias while a stale canonical alias from an older job remains.
        accepted = _RecentLiveTransferSnapshot(
            file_id, 50, 50, 11, 7, 7, "pget", 50, 100,
        )
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots["active.bin"] = accepted
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[file_id] = \
            _RecentLiveTransferSnapshot(file_id, 46, 46, 9, 9, 8, "pget", 46, 100)

        lower = LftpJobStatus(
            7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "",
        )
        lower.path_pair_id = "pair-a"
        lower.total_transfer_state = LftpJobStatus.TransferState(46, 100, 46, 10, 8)
        self.model_builder.set_lftp_statuses([lower])
        direct = self.model_builder.build_read_only_lftp_root_counter_overlays({file_id})
        self.assertIsNotNone(direct)
        assert direct is not None
        self.assertEqual(50, direct[file_id].transferred_size)
        unsafe_active = SystemFile("active.bin", 46, False, is_staging=True)
        unsafe_active.path_pair_id = "pair-a"
        unsafe_active.status_sidecar_ready = True
        unsafe_active.has_staging_collision = True
        self.model_builder.set_active_files([unsafe_active])

        rebuilt = self.model_builder.build_model().get_file(file_id)

        self.assertIsNotNone(baseline.get_file(file_id))
        self.assertEqual(ModelFile.State.DOWNLOADING, rebuilt.state)
        self.assertEqual(50, rebuilt.transferred_size)
        self.assertEqual(50, rebuilt.download_progress)

    def test_same_job_alias_snapshot_fails_closed_for_ambiguous_duplicate_pairs(self):
        file_id = ModelFile.build_file_id("active.bin", "pair-a")
        snapshots = self.model_builder._ModelBuilder__recent_live_transfer_snapshots
        snapshots["legacy-a"] = _RecentLiveTransferSnapshot(
            "active.bin", 40, 40, 1, 1, 7, "pget",
        )
        snapshots["legacy-b"] = _RecentLiveTransferSnapshot(
            "active.bin", 60, 60, 1, 1, 7, "pget",
        )

        resolved_file_id, snapshot = self.model_builder._ModelBuilder__resolve_recent_live_transfer_snapshot_for_job(
            file_id, "active.bin", 7, "pget",
        )

        # A legacy root name has no Path Pair identity.  It must not be
        # selected merely because one duplicate-pair alias happens to occur
        # first or last in the snapshot dictionary.
        self.assertIsNone(resolved_file_id)
        self.assertIsNone(snapshot)

    def test_same_job_singleton_legacy_alias_fails_closed_for_scoped_lookup(self):
        file_id = ModelFile.build_file_id("active.bin", "pair-a")
        wrong_pair_id = ModelFile.build_file_id("active.bin", "pair-b")

        for case, snapshot_key, snapshot_root_file_id in (
                ("unscoped", "legacy-alias", "active.bin"),
                ("wrong-pair", "active.bin", wrong_pair_id),
        ):
            with self.subTest(case=case):
                snapshots = self.model_builder._ModelBuilder__recent_live_transfer_snapshots
                snapshots.clear()
                snapshots[snapshot_key] = _RecentLiveTransferSnapshot(
                    snapshot_root_file_id, 40, 40, 1, 1, 7, "pget",
                )

                resolved_file_id, snapshot = self.model_builder._ModelBuilder__resolve_recent_live_transfer_snapshot_for_job(
                    file_id, "active.bin", 7, "pget",
                )

                self.assertIsNone(resolved_file_id)
                self.assertIsNone(snapshot)
                self.assertIn(snapshot_key, snapshots)

    def test_same_job_alias_snapshot_uses_updated_alias_timestamp_not_dict_order(self):
        file_id = ModelFile.build_file_id("active.bin", "pair-a")
        snapshots = self.model_builder._ModelBuilder__recent_live_transfer_snapshots
        snapshots["alias-a"] = _RecentLiveTransferSnapshot(
            file_id, 50, 50, 601, 1, 7, "pget", updated_at_ns=20,
        )
        snapshots["alias-b"] = _RecentLiveTransferSnapshot(
            file_id, 50, 50, 602, 1, 7, "pget", updated_at_ns=10,
        )
        # Updating an existing dict key does not move it.  Timestamp order is
        # the actual snapshot recency and must win the insertion order above.
        snapshots["alias-a"] = _RecentLiveTransferSnapshot(
            file_id, 50, 50, 603, 1, 7, "pget", updated_at_ns=30,
        )

        _, snapshot = self.model_builder._ModelBuilder__resolve_recent_live_transfer_snapshot_for_job(
            file_id, "active.bin", 7, "pget",
        )

        self.assertIsNotNone(snapshot)
        assert snapshot is not None
        self.assertEqual(603, snapshot.speed)

    def test_scoped_recent_job_alias_orders_reset_and_positive_ties(self):
        root_id = ModelFile.build_file_id("active.bin", "pair-a")
        for case, rows, expected in (
                ("newer-zero", [("strong", 70, 1), ("zero", 0, 3)], "zero"),
                ("older-zero", [("strong", 70, 1), ("zero", 0, 2), ("weak", 5, 3)], "strong"),
                ("positive-tie", [("legacy-a", 70, 2), ("legacy-b", 70, 2)], None),
                ("exact-tie", [("legacy-a", 70, 2), (root_id, 70, 2)], root_id),
        ):
            with self.subTest(case=case):
                builder = ModelBuilder()
                store = builder._ModelBuilder__recent_live_transfer_snapshots
                store.update({
                    key: _RecentLiveTransferSnapshot(root_id, size, size, 1, 1, 7, "pget", updated_at_ns=stamp)
                    for key, size, stamp in rows
                })
                expected_snapshot = store.get(expected) if expected is not None else None
                resolved, chosen = builder._ModelBuilder__resolve_recent_live_transfer_snapshot_for_job(
                    root_id, "active.bin", 7, LftpJobStatus.Type.PGET,
                )
                if expected is None:
                    self.assertIsNone(resolved)
                    self.assertIsNone(chosen)
                    self.assertEqual(len(rows), len(store))
                else:
                    self.assertEqual(root_id, resolved)
                    self.assertIs(expected_snapshot, chosen)
                    self.assertIs(store[root_id], chosen)

    def test_same_job_alias_snapshot_rejects_trailing_revoked_stop_and_queue_identity(self):
        for lifecycle in ("Stop", "Queue"):
            with self.subTest(lifecycle=lifecycle):
                builder = ModelBuilder()
                file_id = ModelFile.build_file_id("active.bin", "pair-a")
                status = LftpJobStatus(
                    7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "",
                )
                status.path_pair_id = "pair-a"
                builder.set_lftp_statuses([status])
                builder._ModelBuilder__recent_live_transfer_snapshots["trailing-alias"] = \
                    _RecentLiveTransferSnapshot(
                        "active.bin", 50, 50, 1, 1, 7, "pget",
                    )

                # The lifecycle operation may leave one trailing old status
                # poll; identity revocation must still suppress its alias.
                builder.evict_transfer_progress_for_lifecycle({file_id})
                resolved_file_id, snapshot = builder._ModelBuilder__resolve_recent_live_transfer_snapshot_for_job(
                    file_id, status.file_id, 7, "pget",
                )

                self.assertIsNone(resolved_file_id)
                self.assertIsNone(snapshot)

    def test_full_build_rejects_counterless_trailing_revoked_stop_and_queue_identity(self):
        for lifecycle in ("Stop", "Queue"):
            with self.subTest(lifecycle=lifecycle):
                builder = ModelBuilder()
                file_id = ModelFile.build_file_id("active.bin", "pair-a")
                remote = SystemFile("active.bin", 100, False, mtime_ns=1_000_000_000)
                remote.path_pair_id = "pair-a"
                local = SystemFile("active.bin", 50, False, is_staging=True)
                local.path_pair_id = "pair-a"
                local.status_sidecar_ready = True
                builder.set_remote_files([remote])
                builder.set_local_files([local])

                running = LftpJobStatus(
                    7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_id, "",
                )
                running.total_transfer_state = LftpJobStatus.TransferState(50, 100, 50, 10, 8)
                builder.set_lftp_statuses([running])
                builder._ModelBuilder__recent_live_transfer_snapshots["active.bin"] = \
                    _RecentLiveTransferSnapshot(
                        "active.bin", 50, 50, 10, 8, 7, "pget",
                    )

                # Stop/Queue revokes the old identity, but one trailing poll
                # can still report that same job without transfer counters.
                builder.evict_transfer_progress_for_lifecycle({file_id})
                trailing = LftpJobStatus(
                    7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_id, "",
                )
                trailing.total_transfer_state = LftpJobStatus.TransferState(None, None, None, 10, 8)
                builder.set_lftp_statuses([trailing])

                model_file = builder.build_model().get_file(file_id)

                self.assertEqual(ModelFile.State.DOWNLOADING, model_file.state)
                self.assertIsNone(model_file.transferred_size)
                self.assertIsNone(model_file.download_progress)

    def test_recent_pget_snapshot_promotion_rejects_mismatch_or_missing_sidecar(self):
        for subset_total, sidecar_ready in ((99, True), (100, False)):
            with self.subTest(subset_total=subset_total, sidecar_ready=sidecar_ready):
                builder = ModelBuilder()
                remote = SystemFile("active.bin", 100, False, mtime_ns=1_000_000_000)
                local = SystemFile("active.bin", 80, False, is_staging=True)
                local.status_sidecar_ready = sidecar_ready
                builder.set_remote_files([remote])
                builder.set_local_files([local])
                high = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "")
                high.total_transfer_state = LftpJobStatus.TransferState(80, 100, 80, 10, 8)
                builder.set_lftp_statuses([high])
                builder.build_model()
                low = LftpJobStatus(2, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "")
                low.total_transfer_state = LftpJobStatus.TransferState(5, subset_total, 5, 10, 8)
                builder.set_lftp_statuses([low])

                overlays = builder.build_read_only_lftp_root_counter_overlays({"active.bin"})

                self.assertIsNotNone(overlays)
                assert overlays is not None
                self.assertLess(overlays["active.bin"].transferred_size, 80)
                self.assertLess(builder.build_model().get_file("active.bin").transferred_size, 80)

    def test_recent_pget_snapshot_promotion_zero_reset_clears_prior_floor(self):
        remote = SystemFile("active.bin", 100, False, mtime_ns=1_000_000_000)
        local = SystemFile("active.bin", 80, False, is_staging=True)
        local.status_sidecar_ready = True
        self.model_builder.set_remote_files([remote])
        self.model_builder.set_local_files([local])
        high = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "")
        high.total_transfer_state = LftpJobStatus.TransferState(80, 100, 80, 10, 8)
        self.model_builder.set_lftp_statuses([high])
        self.model_builder.build_model()
        self.assertEqual(80, self.model_builder.persisted_display_progress_floors()["active.bin"][0])

        reset = LftpJobStatus(2, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "")
        reset.total_transfer_state = LftpJobStatus.TransferState(0, 100, 0, 10, 8)
        self.model_builder.set_lftp_statuses([reset])
        self.assertEqual(0, self.model_builder.build_model().get_file("active.bin").transferred_size)
        self.assertEqual({}, self.model_builder.persisted_display_progress_floors())

        resumed = LftpJobStatus(2, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "")
        resumed.total_transfer_state = LftpJobStatus.TransferState(5, 100, 5, 10, 8)
        self.model_builder.set_lftp_statuses([resumed])
        self.assertEqual(5, self.model_builder.build_model().get_file("active.bin").transferred_size)

    def test_unrelated_source_changes_do_not_rearm_reset_checkpoint(self):
        for change in ("sibling", "root_metadata", "leaf_metadata", "other_root", "other_pair"):
            with self.subTest(change=change):
                builder = ModelBuilder()
                root_id = ModelFile.build_file_id("bundle", "pair-a")
                remote = SystemFile("bundle", 200, True)
                remote.path_pair_id = "pair-a"
                remote.add_child(SystemFile("active.bin", 100, False))
                remote.add_child(SystemFile("sibling.bin", 100, False))
                builder.set_remote_files([remote])

                def local_sources(updated):
                    root = SystemFile("bundle", 90, True, is_staging=True,
                        mtime_ns=2 if updated and change == "root_metadata" else 1)
                    root.path_pair_id = "pair-a"
                    active = SystemFile("active.bin", 80, False, is_staging=True,
                        mtime_ns=2 if updated and change == "leaf_metadata" else 1)
                    active.status_sidecar_ready = True
                    root.add_child(active)
                    sibling = SystemFile("sibling.bin",
                        20 if updated and change == "sibling" else 10, False)
                    root.add_child(sibling)
                    other = SystemFile("other.bin", 2 if updated else 1, False)
                    other.path_pair_id = "pair-b" if change == "other_pair" else "pair-a"
                    return [root, other] if change in ("other_root", "other_pair") else [root]

                def publish(raw):
                    status = LftpJobStatus(7, LftpJobStatus.Type.MIRROR,
                        LftpJobStatus.State.RUNNING, "bundle", "")
                    status.path_pair_id = "pair-a"
                    status.total_transfer_state = LftpJobStatus.TransferState(raw, 200, raw // 2, 1, 1)
                    status.add_active_file_transfer_state("active.bin",
                        LftpJobStatus.TransferState(raw, 100, raw, 1, 1))
                    builder.set_lftp_statuses([status])
                    return builder.build_model().get_file(root_id)

                builder.set_local_files(local_sources(False))
                self.assertEqual(80, publish(80).transferred_size)
                self.assertEqual(0, publish(0).transferred_size)
                builder.set_local_files(local_sources(True))
                root = publish(0)
                self.assertEqual(0, root.transferred_size)
                active = next(child for child in root.iter_children() if child.name == "active.bin")
                self.assertEqual(0, active.transferred_size)

    def test_checkpoint_reset_ignores_proof_rebind_and_file_metadata_adoption(self):
        for nested in (False, True):
            with self.subTest(nested=nested):
                builder = ModelBuilder()
                root_name = "bundle" if nested else "active.bin"
                root_id = ModelFile.build_file_id(root_name, "pair-a")

                def sources(mtime=1):
                    remote = SystemFile("active.bin", 100, False)
                    local = SystemFile("active.bin", 80, False, is_staging=True, mtime_ns=mtime)
                    local.status_sidecar_ready = True
                    if nested:
                        remote_root = SystemFile(root_name, 100, True)
                        remote_root.add_child(remote)
                        local_root = SystemFile(root_name, 80, True, is_staging=True)
                        local_root.add_child(local)
                    else:
                        remote_root, local_root = remote, local
                    remote_root.path_pair_id = local_root.path_pair_id = "pair-a"
                    return remote_root, local_root

                remote, local = sources()
                builder.set_remote_files([remote])
                builder.adopt_local_root_scan_sources({root_id: (local, "scan", 1)})
                builder.set_unknown_local_path_pair_ids({"pair-a"})

                def publish(raw, generation):
                    status = LftpJobStatus(7,
                        LftpJobStatus.Type.MIRROR if nested else LftpJobStatus.Type.PGET,
                        LftpJobStatus.State.RUNNING, root_name, "")
                    status.path_pair_id = "pair-a"
                    status.total_transfer_state = LftpJobStatus.TransferState(raw, 100, raw, 1, 1)
                    if nested:
                        status.add_active_file_transfer_state("active.bin",
                            LftpJobStatus.TransferState(raw, 100, raw, 1, 1))
                    builder.set_lftp_statuses([status])
                    return builder.build_model(local_scan_session="scan", local_scan_generation=generation,
                        reconciled_remote_path_pair_ids={"pair-a"}).get_file(root_id)

                self.assertEqual(80, publish(80, 1).transferred_size)
                self.assertEqual(0, publish(0, 1).transferred_size)
                _, replacement = sources(1 if nested else 2)
                builder.adopt_local_root_scan_sources({root_id: (replacement, "scan", 2)})
                tokens = builder._ModelBuilder__pending_invalidation_tokens
                if nested:
                    self.assertTrue(any(reason == MODEL_BUILDER_INVALIDATION_LOCAL_FILES and
                        affected == frozenset({root_id}) for reason, affected in tokens.values()))
                else:
                    self.assertNotIn(root_id, builder._ModelBuilder__local_root_scan_proofs)
                self.assertEqual(0, publish(0, 2).transferred_size)

    def test_changed_checkpoint_leaf_does_not_rearm_unchanged_sibling_coverage(self):
        builder = ModelBuilder()
        remote = SystemFile("bundle", 200, True)
        for name in ("active.bin", "sibling.bin"):
            remote.add_child(SystemFile(name, 100, False))
        builder.set_remote_files([remote])

        def local_sources(sibling_size):
            root = SystemFile("bundle", 80 + sibling_size, True, is_staging=True)
            for name, size in (("active.bin", 80), ("sibling.bin", sibling_size)):
                leaf = SystemFile(name, size, False, is_staging=True)
                leaf.status_sidecar_ready = True
                root.add_child(leaf)
            return root

        def publish(raw):
            status = LftpJobStatus(7, LftpJobStatus.Type.MIRROR,
                LftpJobStatus.State.RUNNING, "bundle", "")
            status.total_transfer_state = LftpJobStatus.TransferState(raw, 200, raw // 2, 1, 1)
            status.add_active_file_transfer_state("active.bin",
                LftpJobStatus.TransferState(raw, 100, raw, 1, 1))
            builder.set_lftp_statuses([status])
            return builder.build_model().get_file("bundle")

        builder.set_local_files([local_sources(10)])
        self.assertEqual(80, publish(80).transferred_size)
        self.assertEqual(0, publish(0).transferred_size)
        builder.set_local_files([local_sources(20)])
        root = publish(0)
        self.assertEqual(20, root.transferred_size)
        active = next(child for child in root.iter_children() if child.name == "active.bin")
        self.assertEqual(0, active.transferred_size)
        for _ in range(2):
            root = publish(0)
            self.assertEqual(20, root.transferred_size)
            active = next(child for child in root.iter_children() if child.name == "active.bin")
            self.assertEqual(0, active.transferred_size)

    def test_fresh_checkpoint_partial_builds_preserve_parent_evidence_lifetime(self):
        for mode in ("active", "progressive", "pair"):
            with self.subTest(mode=mode):
                builder = ModelBuilder()
                root_id = ModelFile.build_file_id("bundle", "pair-a")
                remote = SystemFile("bundle", 100, True)
                remote.path_pair_id = "pair-a"
                remote.add_child(SystemFile("active.bin", 100, False))

                def local(size):
                    root = SystemFile("bundle", size, True, is_staging=True)
                    root.path_pair_id = "pair-a"
                    leaf = SystemFile("active.bin", size, False, is_staging=True)
                    leaf.status_sidecar_ready = True
                    root.add_child(leaf)
                    return root

                def status(raw):
                    value = LftpJobStatus(7, LftpJobStatus.Type.MIRROR,
                        LftpJobStatus.State.RUNNING, "bundle", "")
                    value.path_pair_id = "pair-a"
                    value.total_transfer_state = LftpJobStatus.TransferState(raw, 100, raw, 1, 1)
                    value.add_active_file_transfer_state("active.bin",
                        LftpJobStatus.TransferState(raw, 100, raw, 1, 1))
                    return value

                builder.set_remote_files([remote])
                builder.set_local_files([local(80)])
                builder.set_lftp_statuses([status(80)])
                builder.build_model()
                builder.set_lftp_statuses([status(0)])
                self.assertEqual(0, builder.build_model().get_file(root_id).transferred_size)
                fresh = local(40)
                if mode == "active":
                    builder.set_local_files([fresh])
                parent_tokens = dict(builder._ModelBuilder__pending_invalidation_tokens)
                if mode == "active":
                    candidate = builder.build_active_transfer_roots({root_id}).model
                elif mode == "progressive":
                    candidate = builder.build_progressive_roots([fresh], [remote], set())
                else:
                    pair_build = builder.build_authoritative_pair_roots("pair-a", [fresh], [remote], set())
                    self.assertIsNotNone(pair_build)
                    candidate = pair_build.model
                self.assertEqual(40, candidate.get_file(root_id).transferred_size)
                self.assertEqual(parent_tokens, builder._ModelBuilder__pending_invalidation_tokens)
                self.assertEqual(40 if mode == "active" else 0,
                    builder.build_model().get_file(root_id).transferred_size)

    def test_root_snapshot_lookup_does_not_promote_only_nested_child(self):
        for pair_id in (None, "pair-a"):
            with self.subTest(pair_id=pair_id):
                builder = ModelBuilder()
                root_id = ModelFile.build_file_id("bundle", pair_id)
                child_id = ModelFile.build_file_id("bundle/active.bin", pair_id)
                snapshot = _RecentLiveTransferSnapshot(root_id, 10, 10, 1, 1,
                    7, "mirror", subset_size_local=10, subset_size_remote=100)
                snapshots = builder._ModelBuilder__recent_live_transfer_snapshots
                snapshots[child_id] = snapshot
                self.assertEqual((None, None),
                    builder._ModelBuilder__resolve_recent_live_transfer_snapshot_for_job(
                        root_id, "bundle", 7, LftpJobStatus.Type.MIRROR))
                self.assertEqual({child_id: snapshot}, snapshots)

    def test_running_zero_bootstrap_survives_rebuilds_and_low_first_counter(self):
        for nested in (False, True):
            for clear_checkpoint in (False, True):
                with self.subTest(nested=nested, clear_checkpoint=clear_checkpoint):
                    builder = ModelBuilder()
                    remote = SystemFile("active.bin", 100, False)
                    local = SystemFile("active.bin", 10, False, is_staging=True)
                    local.status_sidecar_ready = True
                    if nested:
                        remote_root = SystemFile("bundle", 100, True)
                        remote_root.add_child(remote)
                        local_root = SystemFile("bundle", 10, True, is_staging=True)
                        local_root.add_child(local)
                    else:
                        remote_root, local_root = remote, local
                    builder.set_remote_files([remote_root])
                    builder.set_local_files([local_root])
                    root_id = remote_root.name

                    polls = 0

                    def publish(raw):
                        nonlocal polls
                        polls += 1
                        status = LftpJobStatus(7,
                            LftpJobStatus.Type.MIRROR if nested else LftpJobStatus.Type.PGET,
                            LftpJobStatus.State.RUNNING, root_id, "")
                        status.total_transfer_state = LftpJobStatus.TransferState(raw, 100, raw, polls, 1)
                        if nested:
                            status.add_active_file_transfer_state("active.bin",
                                LftpJobStatus.TransferState(raw, 100, raw, 1, 1))
                        builder.set_lftp_statuses([status])
                        if polls in (2, 3):
                            overlays = builder.build_read_only_lftp_root_counter_overlays({root_id})
                            self.assertIsNotNone(overlays)
                            self.assertEqual(10, overlays[root_id].transferred_size)
                            builder.record_read_only_lftp_root_counter_overlays(overlays)
                        model = builder.build_model()
                        self.assertEqual(raw, status.total_transfer_state.size_local)
                        return model

                    for _ in range(3):
                        model = publish(0)
                        self.assertEqual(10, model.get_file(root_id).transferred_size)
                        self.assertEqual(10, (next(model.get_file(root_id).iter_children()) if nested else
                            model.get_file(root_id)).transferred_size)
                    if clear_checkpoint:
                        fresh_local = SystemFile("active.bin", 0, False, is_staging=True)
                        fresh_local.status_sidecar_ready = True
                        if nested:
                            fresh_root = SystemFile("bundle", 0, True, is_staging=True)
                            fresh_root.add_child(fresh_local)
                        else:
                            fresh_root = fresh_local
                        builder.set_local_files([fresh_root])
                        model = publish(0)
                        self.assertEqual(0, model.get_file(root_id).transferred_size)
                        self.assertEqual(0, (next(model.get_file(root_id).iter_children()) if nested else
                            model.get_file(root_id)).transferred_size)
                    else:
                        model = publish(5)
                        self.assertEqual(10, model.get_file(root_id).transferred_size)
                        self.assertEqual(10, (next(model.get_file(root_id).iter_children()) if nested else
                            model.get_file(root_id)).transferred_size)
                        model = publish(0)
                        self.assertEqual(0, model.get_file(root_id).transferred_size)
                        self.assertEqual(0, (next(model.get_file(root_id).iter_children()) if nested else
                            model.get_file(root_id)).transferred_size)
                        model = publish(5)
                        self.assertEqual(5, model.get_file(root_id).transferred_size)
                        self.assertEqual(5, (next(model.get_file(root_id).iter_children()) if nested else
                            model.get_file(root_id)).transferred_size)

    def test_mirror_child_raw_floor_stays_separate_from_root_across_lower_samples(self):
        remote = SystemFile("bundle", 100, True)
        remote.add_child(SystemFile("active.bin", 100, False))
        self.model_builder.set_remote_files([remote])
        for raw in (20, 10, 5):
            status = LftpJobStatus(7, LftpJobStatus.Type.MIRROR,
                LftpJobStatus.State.RUNNING, "bundle", "")
            status.total_transfer_state = LftpJobStatus.TransferState(50, 100, 50, 1, 1)
            status.add_active_file_transfer_state("active.bin",
                LftpJobStatus.TransferState(raw, 100, raw, 1, 1))
            self.model_builder.set_lftp_statuses([status])
            full = self.model_builder.build_model()
            self.assertEqual(50, full.get_file("bundle").transferred_size)
            self.assertEqual(20, next(full.get_file("bundle").iter_children()).transferred_size)
            partial = self.model_builder.build_active_transfer_roots({"bundle"})
            self.assertEqual(full.get_file("bundle"), partial.model.get_file("bundle"))
            snapshots = self.model_builder._ModelBuilder__recent_live_transfer_snapshots
            self.assertEqual(50, snapshots["bundle"].subset_size_local)
            self.assertEqual(20, snapshots["bundle/active.bin"].subset_size_local)
            self.assertEqual(raw, dict(status.get_active_file_transfer_states())["active.bin"].size_local)

    def test_recent_pget_snapshot_promotion_does_not_recreate_stopped_floor(self):
        remote = SystemFile("active.bin", 100, False, mtime_ns=1_000_000_000)
        local = SystemFile("active.bin", 80, False, is_staging=True)
        local.status_sidecar_ready = True
        self.model_builder.set_remote_files([remote])
        self.model_builder.set_local_files([local])
        self.model_builder.set_stopped_files({"active.bin"})
        status = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "")
        status.total_transfer_state = LftpJobStatus.TransferState(80, 100, 80, 10, 8)
        self.model_builder.set_lftp_statuses([status])

        self.model_builder.build_model()

        self.assertEqual({}, self.model_builder.persisted_display_progress_floors())

    def test_active_progress_overlay_rejects_status_retirement_and_active_scan_input(self):
        active = SystemFile("active.bin", 100, False)
        self.model_builder.set_remote_files([active])
        live_model = self.model_builder.build_model()
        status = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "",
        )
        status.total_transfer_state = LftpJobStatus.TransferState(25, 100, 25, 10, 8)
        self.model_builder.set_lftp_statuses([status])
        self.model_builder.set_active_files([SystemFile("active.bin", 25, False)])

        self.assertIsNone(self.model_builder.build_active_progress_overlays(live_model.get_file_ids()))
        self.model_builder.set_active_files([])
        self.model_builder.set_lftp_statuses([])
        self.assertIsNone(self.model_builder.build_active_progress_overlays(live_model.get_file_ids()))

    def test_active_progress_overlay_reports_fixed_admission_outcomes(self):
        # No status-only invalidation cannot enter the overlay path.
        self.assertIsNone(self.model_builder.build_active_progress_overlays(set()))
        self.assertEqual("invalidation_scope", self.model_builder.active_progress_overlay_admission_outcome())
        self.model_builder._ModelBuilder__invalidation_reasons = {
            MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
        }
        self.assertIsNone(self.model_builder.build_active_progress_overlays(set()))
        self.assertEqual("roots", self.model_builder.active_progress_overlay_admission_outcome())

        active = SystemFile("active.bin", 100, False)
        self.model_builder.set_remote_files([active])
        live_model = self.model_builder.build_model()
        running = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "",
        )
        running.total_transfer_state = LftpJobStatus.TransferState(25, 100, 25, 10, 8)
        self.model_builder.set_lftp_statuses([running])
        self.assertIsNone(self.model_builder.build_active_progress_overlays(set()))
        self.assertEqual("unknown_root", self.model_builder.active_progress_overlay_admission_outcome())

        queued_builder = ModelBuilder()
        queued_builder.set_remote_files([SystemFile("active.bin", 100, False)])
        queued_model = queued_builder.build_model()
        queued = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "active.bin", "",
        )
        queued_builder.set_lftp_statuses([queued])
        self.assertIsNone(queued_builder.build_active_progress_overlays(queued_model.get_file_ids()))
        self.assertEqual("invalidation_scope", queued_builder.active_progress_overlay_admission_outcome())

    def test_active_progress_overlay_accepts_same_tick_root_counter_scan_change(self):
        remote = SystemFile("active.bin", 100, False)
        self.model_builder.set_remote_files([remote])
        initial = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "")
        initial.total_transfer_state = LftpJobStatus.TransferState(25, 100, 25, 10, 8)
        self.model_builder.set_lftp_statuses([initial])
        self.model_builder.set_active_files([SystemFile("active.bin", 25, False)])
        live_model = self.model_builder.build_model()

        progressed = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "")
        progressed.total_transfer_state = LftpJobStatus.TransferState(26, 100, 26, 11, 7)
        self.model_builder.set_lftp_statuses([progressed])
        self.model_builder.set_active_files([SystemFile("active.bin", 26, False)])

        overlays = self.model_builder.build_active_progress_overlays(live_model.get_file_ids())
        self.assertIsNotNone(overlays)
        assert overlays is not None
        self.assertEqual(26, overlays["active.bin"].transferred_size)

    def test_active_progress_overlay_applies_compatible_persisted_display_floor(self):
        remote = SystemFile("active.bin", 100, False, mtime_ns=1_000_000_000)
        self.model_builder.set_remote_files([remote])
        initial = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "")
        initial.total_transfer_state = LftpJobStatus.TransferState(25, 100, 25, 10, 8)
        active = SystemFile("active.bin", 25, False, is_staging=True)
        active.status_sidecar_ready = True
        self.model_builder.set_lftp_statuses([initial])
        self.model_builder.set_active_files([active])
        live_model = self.model_builder.build_model()
        regressed = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "")
        regressed.total_transfer_state = LftpJobStatus.TransferState(5, 100, 5, 10, 8)
        self.model_builder.set_lftp_statuses([regressed])
        regressed_active = SystemFile("active.bin", 5, False, is_staging=True)
        regressed_active.status_sidecar_ready = True
        self.model_builder.set_active_files([regressed_active])
        self.model_builder.set_persisted_display_progress_floors({
            "active.bin": (90, 90, 100, 1, 100),
        })

        overlays = self.model_builder.build_active_progress_overlays(live_model.get_file_ids())

        self.assertIsNotNone(overlays)
        assert overlays is not None
        self.assertEqual(90, overlays["active.bin"].transferred_size)
        self.assertEqual(90, overlays["active.bin"].download_progress)

    def test_active_progress_overlay_rejects_mismatched_persisted_display_floor(self):
        remote = SystemFile("active.bin", 100, False, mtime_ns=1_000_000_000)
        self.model_builder.set_remote_files([remote])
        initial = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "")
        initial.total_transfer_state = LftpJobStatus.TransferState(25, 100, 25, 10, 8)
        active = SystemFile("active.bin", 25, False, is_staging=True)
        active.status_sidecar_ready = True
        self.model_builder.set_lftp_statuses([initial])
        self.model_builder.set_active_files([active])
        live_model = self.model_builder.build_model()
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots.clear()
        regressed = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "")
        regressed.total_transfer_state = LftpJobStatus.TransferState(5, 100, 5, 10, 8)
        self.model_builder.set_lftp_statuses([regressed])
        regressed_active = SystemFile("active.bin", 5, False, is_staging=True)
        regressed_active.status_sidecar_ready = True
        self.model_builder.set_active_files([regressed_active])
        self.model_builder.set_persisted_display_progress_floors({
            "active.bin": (90, 90, 100, 1, 99),
        })

        overlays = self.model_builder.build_active_progress_overlays(live_model.get_file_ids())

        self.assertIsNotNone(overlays)
        assert overlays is not None
        self.assertEqual(5, overlays["active.bin"].transferred_size)
        self.assertEqual(5, overlays["active.bin"].download_progress)

    def test_active_progress_overlay_rejects_same_tick_active_tree_change(self):
        remote = SystemFile("active", 100, True)
        self.model_builder.set_remote_files([remote])
        initial = LftpJobStatus(1, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "active", "")
        initial.total_transfer_state = LftpJobStatus.TransferState(25, 100, 25, 10, 8)
        self.model_builder.set_lftp_statuses([initial])
        self.model_builder.set_active_files([SystemFile("active", 25, True)])
        live_model = self.model_builder.build_model()

        progressed = LftpJobStatus(1, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "active", "")
        progressed.total_transfer_state = LftpJobStatus.TransferState(26, 100, 26, 11, 7)
        changed_tree = SystemFile("active", 26, True)
        changed_tree.add_child(SystemFile("new-child", 1, False))
        self.model_builder.set_lftp_statuses([progressed])
        self.model_builder.set_active_files([changed_tree])

        self.assertTrue(self.model_builder.has_changes())
        self.assertIsNone(self.model_builder.build_active_progress_overlays(live_model.get_file_ids()))
        self.assertEqual("topology", self.model_builder.direct_progress_active_scan_equivalence_failure())

    def test_direct_progress_snapshot_rejects_explicit_stop(self):
        root = SystemFile("active.bin", 100, False)
        self.model_builder.set_remote_files([root])
        self.model_builder.set_active_files([SystemFile("active.bin", 40, False)])
        self.model_builder.set_stopped_files({"active.bin"})
        status = LftpJobStatus(
            1, LftpJobStatus.Type.GET, LftpJobStatus.State.RUNNING, "active.bin", "",
        )
        status.total_transfer_state = LftpJobStatus.TransferState(100, 100, 100, 10, 0)
        self.model_builder.set_lftp_statuses([status])

        self.assertFalse(self.model_builder.record_read_only_lftp_root_counter_overlays({
            "active.bin": ActiveProgressOverlay(100, 100, 10, 0),
        }))
        self.assertEqual({}, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)

    def test_direct_progress_overlay_accepts_deep_counter_mtime_churn_and_rejects_identity_changes(self):
        def active_tree(
                leaf_size: int, leaf_mtime_ns: int, *, sidecar_ready: bool = True,
                collision: bool = False, extra_child: bool = False,
        ) -> SystemFile:
            root = SystemFile("active", 20 + leaf_size, True, mtime_ns=100)
            nested = SystemFile("nested", 20 + leaf_size, True, mtime_ns=200)
            leaf = SystemFile("payload.bin", leaf_size, False, mtime_ns=leaf_mtime_ns)
            leaf.status_sidecar_ready = sidecar_ready
            leaf.has_staging_collision = collision
            nested.add_child(leaf)
            if extra_child:
                nested.add_child(SystemFile("new.bin", 1, False, mtime_ns=300))
            root.add_child(nested)
            return root

        def running_status(size_local: int) -> LftpJobStatus:
            status = LftpJobStatus(
                1, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "active", "",
            )
            status.total_transfer_state = LftpJobStatus.TransferState(
                size_local, 100, size_local, 10, 8,
            )
            return status

        remote = active_tree(100, 1)
        self.model_builder.set_remote_files([remote])
        self.model_builder.set_lftp_statuses([running_status(20)])
        self.model_builder.set_active_files([active_tree(10, 1)])
        live_model = self.model_builder.build_model()

        self.model_builder.set_lftp_statuses([running_status(21)])
        self.model_builder.set_active_files([active_tree(11, 2)])
        overlays = self.model_builder.build_active_progress_overlays(live_model.get_file_ids())

        self.assertIsNotNone(overlays)
        self.assertEqual("accepted", self.model_builder.active_progress_overlay_admission_outcome())
        self.model_builder.adopt_active_progress_overlays(live_model)
        self.assertTrue(self.model_builder.has_changes())
        self.assertEqual(
            [MODEL_BUILDER_INVALIDATION_ACTIVE_FILES],
            self.model_builder.active_transfer_delta_diagnostics()["invalidation_reasons"],
        )

        file_builder = ModelBuilder()
        file_builder.set_remote_files([SystemFile("active", 100, False)])
        file_status = LftpJobStatus(
            1, LftpJobStatus.Type.GET, LftpJobStatus.State.RUNNING, "active", "",
        )
        file_status.total_transfer_state = LftpJobStatus.TransferState(20, 100, 20, 10, 8)
        file_builder.set_lftp_statuses([file_status])
        file_builder.set_active_files([SystemFile("active", 10, False, mtime_ns=1)])
        file_model = file_builder.build_model()
        file_status = LftpJobStatus(
            1, LftpJobStatus.Type.GET, LftpJobStatus.State.RUNNING, "active", "",
        )
        file_status.total_transfer_state = LftpJobStatus.TransferState(21, 100, 21, 10, 8)
        file_builder.set_lftp_statuses([file_status])
        file_builder.set_active_files([SystemFile("active", 11, False, mtime_ns=2)])

        self.assertIsNotNone(file_builder.build_active_progress_overlays(file_model.get_file_ids()))
        file_builder.adopt_active_progress_overlays(file_model)
        self.assertTrue(file_builder.has_changes())
        self.assertEqual(
            [MODEL_BUILDER_INVALIDATION_ACTIVE_FILES],
            file_builder.active_transfer_delta_diagnostics()["invalidation_reasons"],
        )

        barrier_builder = ModelBuilder()
        barrier_builder.set_remote_files([active_tree(100, 1)])
        barrier_builder.set_lftp_statuses([running_status(20)])
        barrier_builder.set_active_files([active_tree(10, 1)])
        barrier_model = barrier_builder.build_model()
        barrier_builder.set_lftp_statuses([running_status(21)])
        barrier_builder.set_active_files([active_tree(11, 2, extra_child=True)])
        self.assertIsNone(barrier_builder.build_active_progress_overlays(barrier_model.get_file_ids()))
        barrier_builder.set_lftp_statuses([running_status(22)])
        barrier_builder.set_active_files([active_tree(12, 3, extra_child=True)])
        self.assertIsNone(barrier_builder.build_active_progress_overlays(barrier_model.get_file_ids()))
        self.assertEqual("invalidation_scan", barrier_builder.active_progress_overlay_admission_outcome())
        barrier_model = barrier_builder.build_model()
        barrier_builder.set_lftp_statuses([running_status(23)])
        barrier_builder.set_active_files([active_tree(13, 4, extra_child=True)])
        self.assertIsNotNone(barrier_builder.build_active_progress_overlays(barrier_model.get_file_ids()))

        discovery_builder = ModelBuilder()
        discovery_builder.set_remote_files([active_tree(100, 1)])
        discovery_builder.set_lftp_statuses([running_status(20)])
        discovery_builder.set_active_files([])
        discovery_model = discovery_builder.build_model()
        discovery_builder.set_lftp_statuses([running_status(21)])
        discovery_builder.set_active_files([active_tree(11, 2)])
        self.assertIsNone(discovery_builder.build_active_progress_overlays(discovery_model.get_file_ids()))
        discovery_builder.set_lftp_statuses([running_status(22)])
        discovery_builder.set_active_files([active_tree(12, 3)])
        self.assertIsNone(discovery_builder.build_active_progress_overlays(discovery_model.get_file_ids()))
        self.assertEqual("invalidation_scan", discovery_builder.active_progress_overlay_admission_outcome())

        for case, kwargs in (
                ("sidecar", {"sidecar_ready": False}),
                ("collision", {"collision": True}),
                ("topology", {"extra_child": True}),
        ):
            with self.subTest(case=case):
                builder = ModelBuilder()
                builder.set_remote_files([active_tree(100, 1)])
                builder.set_lftp_statuses([running_status(20)])
                builder.set_active_files([active_tree(10, 1)])
                model = builder.build_model()
                builder.set_lftp_statuses([running_status(21)])
                builder.set_active_files([active_tree(11, 2, **kwargs)])

                self.assertIsNone(builder.build_active_progress_overlays(model.get_file_ids()))
                self.assertNotEqual("accepted", builder.active_progress_overlay_admission_outcome())
                self.assertTrue(builder.has_changes())
                self.assertEqual(case, builder.direct_progress_active_scan_equivalence_failure())

    def test_direct_progress_barrier_is_scoped_to_unsafe_active_roots(self):
        def active_tree(name: str, size: int, mtime_ns: int, extra_children: int = 0) -> SystemFile:
            root = SystemFile(name, size, True, mtime_ns=100)
            root.add_child(SystemFile("payload.bin", size, False, mtime_ns=mtime_ns))
            for index in range(extra_children):
                root.add_child(SystemFile(f"extra-{index}.bin", 1, False, mtime_ns=300 + index))
            return root

        def running_status(job_id: int, name: str, size: int) -> LftpJobStatus:
            status = LftpJobStatus(
                job_id, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, name, "",
            )
            status.total_transfer_state = LftpJobStatus.TransferState(size, 100, size, 10, 8)
            return status

        builder = ModelBuilder()
        builder.set_remote_files([
            active_tree("unsafe", 100, 1), active_tree("target", 100, 1),
        ])
        builder.set_lftp_statuses([
            running_status(1, "unsafe", 20), running_status(2, "target", 20),
        ])
        builder.set_active_files([
            active_tree("unsafe", 10, 1), active_tree("target", 10, 1),
        ])
        model = builder.build_model()

        builder.set_lftp_statuses([
            running_status(1, "unsafe", 21), running_status(2, "target", 20),
        ])
        builder.set_active_files([
            active_tree("unsafe", 10, 1, extra_children=1), active_tree("target", 10, 1),
        ])
        self.assertIsNone(builder.build_active_progress_overlays(model.get_file_ids()))
        self.assertEqual({"unsafe"}, builder._ModelBuilder__direct_progress_active_scan_blocked_root_file_ids)

        builder.set_lftp_statuses([
            running_status(1, "unsafe", 21), running_status(2, "target", 21),
        ])
        builder.set_active_files([
            active_tree("unsafe", 10, 1, extra_children=1), active_tree("target", 11, 2),
        ])
        self.assertIsNotNone(
            builder.build_active_progress_overlays(model.get_file_ids()),
            builder.active_progress_overlay_admission_outcome(),
        )

        builder.set_lftp_statuses([
            running_status(1, "unsafe", 22), running_status(2, "target", 21),
        ])
        builder.set_active_files([
            active_tree("unsafe", 10, 1, extra_children=2), active_tree("target", 11, 2),
        ])
        self.assertIsNone(builder.build_active_progress_overlays(model.get_file_ids()))
        self.assertNotEqual("accepted", builder.active_progress_overlay_admission_outcome())

    def test_active_progress_overlay_rejects_mixed_pending_active_root(self):
        self.model_builder.set_remote_files([
            SystemFile("active.bin", 100, False), SystemFile("unrelated.bin", 100, False),
        ])
        initial = LftpJobStatus(1, LftpJobStatus.Type.GET, LftpJobStatus.State.RUNNING, "active.bin", "")
        initial.total_transfer_state = LftpJobStatus.TransferState(25, 100, 25, 10, 8)
        self.model_builder.set_lftp_statuses([initial])
        self.model_builder.set_active_files([SystemFile("active.bin", 25, False)])
        live_model = self.model_builder.build_model()
        progressed = LftpJobStatus(1, LftpJobStatus.Type.GET, LftpJobStatus.State.RUNNING, "active.bin", "")
        progressed.total_transfer_state = LftpJobStatus.TransferState(26, 100, 26, 11, 7)
        self.model_builder.set_lftp_statuses([progressed])
        self.model_builder.set_active_files([
            SystemFile("active.bin", 26, False), SystemFile("unrelated.bin", 1, False),
        ])

        self.assertIsNone(self.model_builder.build_active_progress_overlays(live_model.get_file_ids()))

    def test_active_progress_overlay_rejects_display_union_projection(self):
        remote = SystemFile("active.bin", 100, False)
        self.model_builder.set_remote_files([remote])
        initial = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "")
        initial.total_transfer_state = LftpJobStatus.TransferState(25, 100, 25, 10, 8)
        self.model_builder.set_lftp_statuses([initial])
        self.model_builder.set_active_files([SystemFile("active.bin", 25, False)])
        live_model = self.model_builder.build_model()
        progressed = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "")
        progressed.total_transfer_state = LftpJobStatus.TransferState(26, 100, 26, 11, 7)
        self.model_builder.set_lftp_statuses([progressed])
        self.model_builder.set_active_files([SystemFile("active.bin", 26, False)])

        self.assertIsNone(self.model_builder.build_active_progress_overlays(
            live_model.get_file_ids(), lambda _: False,
        ))
        self.assertEqual("invalidation_overlay", self.model_builder.active_progress_overlay_admission_outcome())

    def test_active_progress_overlay_classifies_non_lftp_invalidation_categories(self):
        cases = (
            (lambda builder: builder.set_remote_files([SystemFile("scan.bin", 1, False)]), "invalidation_scan"),
            (lambda builder: builder.set_stopped_files({"stopped.bin"}), "invalidation_lifecycle"),
            (lambda builder: builder.set_downloaded_timestamps({"overlay.bin": 1.0}), "invalidation_overlay"),
            (lambda builder: builder.request_rebuild(), "invalidation_authority"),
            (lambda builder: builder.set_unknown_local_path_pair_ids({"pair-a"}), "invalidation_unknown"),
        )
        for configure, expected in cases:
            with self.subTest(expected=expected):
                builder = ModelBuilder()
                configure(builder)
                self.assertIsNone(builder.build_active_progress_overlays(set()))
                self.assertEqual(expected, builder.active_progress_overlay_admission_outcome())

        mixed = ModelBuilder()
        mixed.set_remote_files([SystemFile("scan.bin", 1, False)])
        mixed.set_stopped_files({"stopped.bin"})
        self.assertIsNone(mixed.build_active_progress_overlays(set()))
        self.assertEqual("invalidation_mixed", mixed.active_progress_overlay_admission_outcome())

    def test_active_progress_overlay_reports_global_safety_without_identifiers(self):
        first = SystemFile("same.bin", 100, False)
        first.path_pair_id = "pair-a"
        second = SystemFile("same.bin", 100, False)
        second.path_pair_id = "pair-b"
        self.model_builder.set_remote_files([first, second])
        self.model_builder.set_extracted_files({"same.bin"})
        live_model = self.model_builder.build_model()
        status = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "same.bin", "",
        )
        status.path_pair_id = "pair-a"
        status.total_transfer_state = LftpJobStatus.TransferState(25, 100, 25, 10, 8)
        self.model_builder.set_lftp_statuses([status])

        self.assertIsNone(self.model_builder.build_active_progress_overlays(live_model.get_file_ids()))
        self.assertEqual("global_safety", self.model_builder.active_progress_overlay_admission_outcome())

    def test_active_transfer_delta_selected_tree_matches_full_build_and_keeps_ownership(self):
        remote_root = SystemFile("selected", 100, True)
        remote_root.path_pair_id = "pair-a"
        nested = SystemFile("nested", 60, True)
        nested.add_child(SystemFile("first.bin", 30, False))
        nested.add_child(SystemFile("second.bin", 30, False))
        remote_root.add_child(nested)
        remote_root.add_child(SystemFile("root.bin", 40, False))
        status = LftpJobStatus(
            1, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "selected", "",
        )
        status.path_pair_id = "pair-a"
        status.total_transfer_state = LftpJobStatus.TransferState(40, 100, 40, 5, 12)

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_lftp_statuses([status])
        full_model = self.model_builder.build_model()
        root_file_id = ModelFile.build_file_id("selected", "pair-a")
        partial = self.model_builder.build_active_transfer_roots({root_file_id})

        full_root = full_model.get_file(root_file_id)
        partial_root = partial.model.get_file(root_file_id)
        self.assertEqual(full_root, partial_root)
        self.assertIsNot(full_root, partial_root)
        self.assertEqual(
            [(child.name, child.full_path, child.file_id) for child in full_root.iter_children()],
            [(child.name, child.full_path, child.file_id) for child in partial_root.iter_children()],
        )
        for child in partial_root.iter_children():
            self.assertIs(partial_root, child.parent)
            for descendant in child.iter_children():
                self.assertIs(child, descendant.parent)

    def test_active_transfer_delta_reads_only_requested_sources_in_each_wide_pair(self):
        class IndexedSources(dict):
            def items(self):
                raise AssertionError("A single matching root does not need a source-bucket scan")

        roots, local_roots = [], []
        statuses = []
        for index, pair in enumerate(("pair-a", "pair-b")):
            for name in ("transfer.bin", "idle-1.bin", "idle-2.bin"):
                source = SystemFile(name, 100)
                source.path_pair_id = pair
                roots.append(source)
                local = SystemFile(name, 5, is_staging=True) if name == "transfer.bin" else source
                local.path_pair_id = pair
                local_roots.append(local)
            status = LftpJobStatus(index, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "transfer.bin", "")
            status.path_pair_id = pair
            status.total_transfer_state = LftpJobStatus.TransferState(20 + index, 100, 20 + index, 10, 4)
            statuses.append(status)

        self.model_builder.set_remote_files(roots)
        self.model_builder.set_local_files(local_roots)
        self.model_builder.set_lftp_statuses(statuses)
        for name in ("_ModelBuilder__local_files_by_pair", "_ModelBuilder__remote_files_by_pair"):
            buckets = getattr(self.model_builder, name)
            setattr(self.model_builder, name, {pair: IndexedSources(sources) for pair, sources in buckets.items()})

        selected = {status.file_id for status in statuses}
        partial = self.model_builder.build_active_transfer_roots(selected).model
        self.assertEqual(selected, partial.get_file_ids())
        for status in statuses:
            self.assertEqual(status.total_transfer_state.size_local, partial.get_file(status.file_id).transferred_size)

    def test_active_transfer_delta_builds_each_selected_child_identity_once(self):
        remote_root = SystemFile("selected", 120, True)
        remote_root.path_pair_id = "pair-a"
        child_names = ["child-{:03d}.bin".format(index) for index in range(24)]
        for child_name in child_names:
            remote_root.add_child(SystemFile(child_name, 5, False))

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.build_model()
        root_file_id = ModelFile.build_file_id("selected", "pair-a")
        expected_child_paths = {os.path.join("selected", name) for name in child_names}

        with patch.object(ModelFile, "build_file_id", wraps=ModelFile.build_file_id) as build_file_id:
            self.model_builder.build_active_transfer_roots({root_file_id})

        selected_child_calls = [
            call for call in build_file_id.call_args_list
            if call.args and call.args[0] in expected_child_paths
        ]
        self.assertEqual(expected_child_paths, {call.args[0] for call in selected_child_calls})
        self.assertEqual(len(expected_child_paths), len(selected_child_calls))

    def test_build_local_subtree_memo_preserves_presentation_and_transferable_facts(self):
        remote_root = SystemFile("sample-directory", 30, True)
        remote_nested = SystemFile("nested", 20, True)
        remote_nested.add_child(SystemFile("first.bin", 10, False))
        remote_nested.add_child(SystemFile("second.bin", 10, False))
        remote_root.add_child(remote_nested)
        remote_root.add_child(SystemFile("root.bin", 10, False))
        local_root = SystemFile("sample-directory", 30, True)
        local_nested = SystemFile("nested", 20, True)
        local_nested.add_child(SystemFile("first.bin", 10, False))
        local_nested.add_child(SystemFile("second.bin", 10, False))
        local_root.add_child(local_nested)
        local_root.add_child(SystemFile("root.bin", 10, False))

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        model = self.model_builder.build_model()
        built_root = model.get_file("sample-directory")
        effective_local_root = self.model_builder._ModelBuilder__build_effective_local_files()[
            "sample-directory"
        ]

        def assert_facts(remote_file, local_file, model_file):
            self.assertEqual(
                ModelBuilder._ModelBuilder__directory_leaves_cover_remote_for_presentation(
                    remote_file, local_file
                ),
                model_file.complete_local_coverage,
            )
            self.assertEqual(
                ModelBuilder._ModelBuilder__has_remote_transferable_content(remote_file),
                model_file.remote_has_transferable_content,
            )
            local_children = {
                child.name: child for child in local_file.iter_children()
            } if local_file is not None and local_file.is_dir else {}
            model_children = {child.name: child for child in model_file.iter_children()}
            for remote_child in remote_file.iter_children():
                assert_facts(
                    remote_child,
                    local_children.get(remote_child.name),
                    model_children[remote_child.name],
                )

        assert_facts(remote_root, effective_local_root, built_root)

    def test_build_local_subtree_memo_caches_directories_and_refreshes_replaced_coverage(self):
        remote_root = SystemFile("sample-directory", 30, True)
        remote_nested = SystemFile("nested", 20, True)
        remote_nested.add_child(SystemFile("first.bin", 10, False))
        remote_nested.add_child(SystemFile("second.bin", 10, False))
        remote_root.add_child(remote_nested)
        remote_root.add_child(SystemFile("root.bin", 10, False))
        local_root = SystemFile("sample-directory", 30, True)
        local_nested = SystemFile("nested", 20, True)
        local_nested.add_child(SystemFile("first.bin", 10, False))
        local_nested.add_child(SystemFile("second.bin", 10, False))
        local_root.add_child(local_nested)
        local_root.add_child(SystemFile("root.bin", 10, False))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

        with patch.object(
                ModelBuilder,
                "_ModelBuilder__build_local_predicate_key",
                wraps=ModelBuilder._ModelBuilder__build_local_predicate_key,
        ) as memo_key:
            initial = self.model_builder.build_model().get_file("sample-directory")
            self.assertTrue(initial.complete_local_coverage)

            replacement = SystemFile("sample-directory", 29, True)
            replacement.add_child(SystemFile("root.bin", 10, False))
            incomplete_nested = SystemFile("nested", 19, True)
            incomplete_nested.add_child(SystemFile("first.bin", 9, False))
            colliding_leaf = SystemFile("second.bin", 10, False)
            colliding_leaf.has_staging_collision = True
            incomplete_nested.add_child(colliding_leaf)
            replacement.add_child(incomplete_nested)
            self.model_builder.set_local_files([replacement])
            rebuilt = self.model_builder.build_model().get_file("sample-directory")
            self.assertFalse(rebuilt.complete_local_coverage)
            self.assertTrue(rebuilt.remote_has_transferable_content)
            nested = next(child for child in rebuilt.iter_children() if child.name == "nested")
            self.assertFalse(nested.complete_local_coverage)
            self.assertTrue(all(not leaf.complete_local_coverage for leaf in nested.iter_children()))

        # A directory walk can be reused by its child render. Leaf and missing
        # source checks are constant-time and do not need memo keys.
        self.assertTrue(memo_key.call_args_list)
        for key_call in memo_key.call_args_list:
            predicate, remote, local = key_call.args
            self.assertTrue(remote.is_dir, predicate)
            if predicate == "presentation_coverage":
                self.assertTrue(local.is_dir)

    def test_active_transfer_delta_nested_lifecycle_overlay_matches_full_build(self):
        remote_root = SystemFile("selected", 400, True)
        remote_root.path_pair_id = "pair-a"
        nested = SystemFile("nested", 300, True)
        deeper = SystemFile("deeper", 260, True)
        downloaded = SystemFile("downloaded.bin", 80, False)
        finalized = SystemFile("finalized.bin", 90, False)
        stopped = SystemFile("stopped.bin", 70, False)
        active = SystemFile("active.bin", 20, False)
        for child in (downloaded, finalized, stopped, active):
            deeper.add_child(child)
        nested.add_child(deeper)
        remote_root.add_child(nested)

        root_file_id = ModelFile.build_file_id("selected", "pair-a")
        downloaded_id = ModelFile.build_file_id("selected/nested/deeper/downloaded.bin", "pair-a")
        finalized_id = ModelFile.build_file_id("selected/nested/deeper/finalized.bin", "pair-a")
        stopped_id = ModelFile.build_file_id("selected/nested/deeper/stopped.bin", "pair-a")
        active_id = ModelFile.build_file_id("selected/nested/deeper/active.bin", "pair-a")
        status = LftpJobStatus(
            1, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "selected", "",
        )
        status.path_pair_id = "pair-a"
        status.total_transfer_state = LftpJobStatus.TransferState(200, 400, 50, 10, 20)
        status.add_active_file_transfer_state(
            "nested/deeper/active.bin", LftpJobStatus.TransferState(20, 20, 100, 10, 0),
        )

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_lftp_statuses([status])
        self.model_builder.set_downloaded_files({downloaded_id})
        self.model_builder.set_downloaded_timestamps({downloaded_id: 1760000010.0})
        self.model_builder.set_final_move_succeeded_files({finalized_id})
        self.model_builder.set_stopped_files({stopped_id})
        full_model = self.model_builder.build_model()
        partial = self.model_builder.build_active_transfer_roots({root_file_id})

        full_root = full_model.get_file(root_file_id)
        partial_root = partial.model.get_file(root_file_id)
        self.assertEqual(full_root, partial_root)
        self.assertIsNot(full_root, partial_root)

        def find_by_id(model_file, file_id):
            if model_file.file_id == file_id:
                return model_file
            for child in model_file.iter_children():
                found = find_by_id(child, file_id)
                if found is not None:
                    return found
            return None

        full_active = find_by_id(full_root, active_id)
        partial_active = find_by_id(partial_root, active_id)
        self.assertIsNotNone(full_active)
        self.assertIsNotNone(partial_active)
        self.assertEqual(ModelFile.State.DOWNLOADING, full_active.state)
        self.assertEqual(20, full_active.transferred_size)
        self.assertEqual(full_active, partial_active)
        downloaded_file = find_by_id(full_root, downloaded_id)
        finalized_file = find_by_id(full_root, finalized_id)
        stopped_file = find_by_id(full_root, stopped_id)
        self.assertIsNotNone(downloaded_file)
        self.assertIsNotNone(finalized_file)
        self.assertIsNotNone(stopped_file)
        self.assertEqual(1760000010.0, downloaded_file.downloaded_timestamp.timestamp())
        self.assertTrue(finalized_file.final_move_succeeded)
        self.assertTrue(stopped_file.explicitly_stopped)

        def assert_ownership(model_file):
            for child in model_file.iter_children():
                self.assertIs(model_file, child.parent)
                assert_ownership(child)

        assert_ownership(partial_root)

    def test_active_transfer_delta_nested_size_aggregation_stops_at_live_ancestor(self):
        remote_root = SystemFile("selected", 1000, True)
        remote_root.path_pair_id = "pair-a"
        remote_nested = SystemFile("nested", 800, True)
        remote_nested.add_child(SystemFile("leaf.bin", 800, False))
        remote_root.add_child(remote_nested)
        active_root = SystemFile("selected", 500, True, is_staging=True)
        active_root.path_pair_id = "pair-a"
        active_nested = SystemFile("nested", 400, True, is_staging=True)
        active_nested.add_child(SystemFile("leaf.bin", 250, False, is_staging=True))
        active_root.add_child(active_nested)

        root_file_id = ModelFile.build_file_id("selected", "pair-a")
        nested_file_id = ModelFile.build_file_id("selected/nested", "pair-a")
        leaf_file_id = ModelFile.build_file_id("selected/nested/leaf.bin", "pair-a")
        status = LftpJobStatus(
            1, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "selected", "",
        )
        status.path_pair_id = "pair-a"
        status.total_transfer_state = LftpJobStatus.TransferState(500, 1000, 50, 10, 50)
        status.add_active_file_transfer_state(
            "nested", LftpJobStatus.TransferState(400, 800, 50, 10, 40),
        )
        status.add_active_file_transfer_state(
            "nested/leaf.bin", LftpJobStatus.TransferState(250, 800, 31, 10, 55),
        )

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_active_files([active_root])
        self.model_builder.set_lftp_statuses([status])
        full_model = self.model_builder.build_model()
        partial = self.model_builder.build_active_transfer_roots({root_file_id})

        def find_by_id(model_file, file_id):
            if model_file.file_id == file_id:
                return model_file
            for child in model_file.iter_children():
                found = find_by_id(child, file_id)
                if found is not None:
                    return found
            return None

        for model in (full_model, partial.model):
            root = model.get_file(root_file_id)
            nested = find_by_id(root, nested_file_id)
            leaf = find_by_id(root, leaf_file_id)
            self.assertIsNotNone(nested)
            self.assertIsNotNone(leaf)
            self.assertEqual(500, root.transferred_size)
            self.assertEqual(400, nested.transferred_size)
            self.assertEqual(250, leaf.transferred_size)
            self.assertNotEqual(
                650, root.transferred_size,
            )
            self.assertNotEqual(
                650, nested.transferred_size,
            )
        self.assertEqual(full_model.get_file(root_file_id), partial.model.get_file(root_file_id))

    def test_active_transfer_delta_falls_back_for_unknown_or_terminal_status_root(self):
        self.model_builder.set_remote_files([SystemFile("known.bin", 100, False)])
        live_model = self.model_builder.build_model()

        unknown = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "unknown.bin", "",
        )
        self.model_builder.set_lftp_statuses([unknown])
        self.assertIsNone(self.model_builder.active_transfer_delta_file_ids(live_model.get_file_ids()))
        self.assertEqual(
            "unknown_root", self.model_builder.active_transfer_delta_diagnostics()["selector_failure"],
        )

    def test_active_transfer_delta_publishes_single_stopped_root_without_full_rebuild(self):
        self.model_builder.set_remote_files([SystemFile("active.bin", 100, False)])
        status = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "",
        )
        status.total_transfer_state = LftpJobStatus.TransferState(25, 100, 25, 10, 8)
        self.model_builder.set_lftp_statuses([status])
        live_model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DOWNLOADING, live_model.get_file("active.bin").state)

        self.model_builder.set_stopped_files({"active.bin"})

        self.assertEqual(
            {"active.bin"},
            self.model_builder.active_transfer_delta_file_ids(live_model.get_file_ids()),
        )
        partial = self.model_builder.build_active_transfer_roots({"active.bin"})
        self.assertEqual(ModelFile.State.DEFAULT, partial.model.get_file("active.bin").state)

        self.model_builder.build_model()
        self.model_builder.set_lftp_statuses([])
        self.assertEqual(
            {"active.bin"},
            self.model_builder.active_transfer_delta_file_ids(live_model.get_file_ids()),
        )

    def test_active_transfer_delta_accepts_known_downloaded_timestamp_change(self):
        self.model_builder.set_remote_files([SystemFile("active.bin", 100, False)])
        live_model = self.model_builder.build_model()

        self.model_builder.set_downloaded_timestamps({"active.bin": 10.0})

        self.assertEqual(
            {"active.bin"},
            self.model_builder.active_transfer_delta_file_ids(live_model.get_file_ids()),
        )
        partial = self.model_builder.build_active_transfer_roots({"active.bin"})
        self.assertEqual({"active.bin"}, partial.model.get_file_ids())

    def test_active_transfer_delta_rejects_stale_timestamp_overlay_but_keeps_same_overlay_fast(self):
        self.model_builder.set_remote_files([SystemFile("active.bin", 100, False)])
        self.model_builder.set_downloaded_files({"active.bin"})
        self.model_builder.set_downloaded_timestamps({"active.bin": 1760000010.0})
        live_model = self.model_builder.build_model()

        # Reapplying the same persisted map does not advance the overlay, so
        # ordinary active-status repainting remains bounded to its one root.
        self.model_builder.set_downloaded_timestamps({"active.bin": 1760000010.0})
        status = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "",
        )
        status.total_transfer_state = LftpJobStatus.TransferState(25, 100, 25, 10, 8)
        self.model_builder.set_lftp_statuses([status])
        root_ids = self.model_builder.active_transfer_delta_file_ids(live_model.get_file_ids())
        self.assertEqual({"active.bin"}, root_ids)
        assert root_ids is not None
        partial = self.model_builder.build_active_transfer_roots(root_ids)
        self.assertTrue(self.model_builder.authorize_active_transfer_delta(
            live_model.get_file_ids(), root_ids, partial, live_model,
        ))

        # A fresh timestamp changes the overlay, so retaining any old live
        # root would be unsafe and the caller must use the full-build path.
        self.model_builder.set_downloaded_timestamps({"active.bin": 1760000020.0})
        root_ids = self.model_builder.active_transfer_delta_file_ids(live_model.get_file_ids())
        self.assertEqual({"active.bin"}, root_ids)
        assert root_ids is not None
        partial = self.model_builder.build_active_transfer_roots(root_ids)
        self.assertFalse(self.model_builder.authorize_active_transfer_delta(
            live_model.get_file_ids(), root_ids, partial, live_model,
        ))

    def test_confirmed_local_delete_evicts_transfer_snapshots_as_exact_root_delta(self):
        remote = SystemFile("active.bin", 100, False)
        remote.path_pair_id = "pair-a"
        local = SystemFile("active.bin", 25, False, is_staging=True)
        local.path_pair_id = "pair-a"
        active = SystemFile("active.bin", 25, False)
        active.path_pair_id = "pair-a"
        status = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING,
            "active.bin", "",
        )
        status.path_pair_id = "pair-a"
        status.total_transfer_state = LftpJobStatus.TransferState(25, 100, 25, 10, 8)
        self.model_builder.set_remote_files([remote])
        self.model_builder.set_local_files([local])
        self.model_builder.set_active_files([active])
        self.model_builder.set_lftp_statuses([status])
        live_model = self.model_builder.build_model()
        file_id = ModelFile.build_file_id("active.bin", "pair-a")

        self.model_builder.set_stopped_files({file_id})
        self.model_builder.build_model()
        self.model_builder.set_lftp_statuses([])
        self.model_builder.confirm_local_deletions({file_id})

        self.assertEqual(
            {file_id},
            self.model_builder.active_transfer_delta_file_ids(live_model.get_file_ids()),
        )
        partial = self.model_builder.build_active_transfer_roots({file_id})
        deleted = partial.model.get_file(file_id)
        self.assertFalse(deleted.local_present)
        self.assertIsNone(deleted.local_size)
        self.assertEqual(ModelFile.State.DEFAULT, deleted.state)

    def test_confirmed_nested_delete_prunes_only_exact_pair_local_and_active_projection(self):
        mtime_ns = 1_700_000_000_000_000_000

        def add_pair_tree(pair_id, root_name="release"):
            # Preserve an unrelated aggregate offset: partial scan roots may
            # legitimately disagree with the currently retained child sum.
            remote_root = SystemFile(root_name, 350, True)
            remote_root.path_pair_id = pair_id
            remote_root.add_child(SystemFile("deleted.bin", 100, False, mtime_ns=mtime_ns))
            remote_root.add_child(SystemFile("keep.bin", 200, False, mtime_ns=mtime_ns))
            local_root = SystemFile(root_name, 350, True)
            local_root.path_pair_id = pair_id
            local_root.add_child(SystemFile("deleted.bin", 100, False, mtime_ns=mtime_ns))
            local_root.add_child(SystemFile("keep.bin", 200, False, mtime_ns=mtime_ns))
            return remote_root, local_root

        remote_a, local_a = add_pair_tree("pair-a")
        remote_b, local_b = add_pair_tree("pair-b")
        self.model_builder.set_remote_files([remote_a, remote_b])
        self.model_builder.set_local_files([local_a, local_b])
        before = self.model_builder.build_model()
        root_a_id = before.get_file(ModelFile.build_file_id("release", "pair-a")).file_id
        deleted_id = next(
            child.file_id for child in before.get_file(root_a_id).get_children()
            if child.name == "deleted.bin"
        )
        self.assertEqual(
            ModelFile.build_file_id(os.path.join("release", "deleted.bin"), "pair-a"),
            deleted_id,
        )
        original_local_a = local_a.to_dict()
        original_remote_a = remote_a.to_dict()

        self.model_builder.confirm_local_deletions({deleted_id})

        after = self.model_builder.build_model()
        deleted = next(
            child for child in after.get_file(root_a_id).get_children()
            if child.name == "deleted.bin"
        )
        keep = next(
            child for child in after.get_file(root_a_id).get_children()
            if child.name == "keep.bin"
        )
        self.assertFalse(deleted.local_present)
        self.assertEqual(ModelFile.State.DEFAULT, deleted.state)
        self.assertTrue(keep.local_present)
        self.assertEqual(250, after.get_file(root_a_id).local_size)
        self.assertEqual(("keep.bin",), self.model_builder.get_trusted_final_leaf_paths(root_a_id))
        pair_b_root = after.get_file(ModelFile.build_file_id("release", "pair-b"))
        pair_b_deleted = next(
            child for child in pair_b_root.get_children() if child.name == "deleted.bin"
        )
        self.assertTrue(pair_b_deleted.local_present)
        self.assertEqual(original_local_a, local_a.to_dict())
        self.assertEqual(original_remote_a, remote_a.to_dict())

        # A recovery active tree is another retained local projection. Its
        # exact target must disappear while the active sibling and source
        # object survive the copy-on-write update.
        active_builder = ModelBuilder()
        remote_active, active_root = add_pair_tree("pair-active")
        active_builder.set_remote_files([remote_active])
        active_builder.set_active_files([active_root])
        active_before = active_builder.build_model()
        active_root_id = active_before.get_file(ModelFile.build_file_id("release", "pair-active")).file_id
        active_deleted_id = next(
            child.file_id for child in active_before.get_file(active_root_id).get_children()
            if child.name == "deleted.bin"
        )
        original_active_tree = active_root.to_dict()

        active_builder.confirm_local_deletions({active_deleted_id})

        active_after = active_builder.build_model()
        active_deleted = next(
            child for child in active_after.get_file(active_root_id).get_children()
            if child.name == "deleted.bin"
        )
        active_keep = next(
            child for child in active_after.get_file(active_root_id).get_children()
            if child.name == "keep.bin"
        )
        self.assertFalse(active_deleted.local_present)
        self.assertTrue(active_keep.local_present)
        self.assertEqual(250, active_after.get_file(active_root_id).local_size)
        self.assertEqual(original_active_tree, active_root.to_dict())

        cached_after = active_builder.build_model()
        unknown_id = ModelFile.build_file_id(os.path.join("release", "missing.bin"), "pair-active")
        active_builder.confirm_local_deletions({unknown_id})
        self.assertIs(cached_after, active_builder.build_model())

    def test_nested_delete_walks_only_exact_segments_and_pair(self):
        mtime_ns = 1_700_000_000_000_000_000

        def add_tree(pair_id):
            root = SystemFile("release", 450, True)
            root.path_pair_id = pair_id
            branch = SystemFile("branch", 350, True)
            nested = SystemFile("nested", 300, True)
            nested.add_child(SystemFile("deleted.bin", 100, False, mtime_ns=mtime_ns))
            nested.add_child(SystemFile("keep.bin", 200, False, mtime_ns=mtime_ns))
            branch.add_child(nested)
            prefix_sibling = SystemFile("branch-copy", 100, True)
            prefix_sibling.add_child(SystemFile("deleted.bin", 100, False, mtime_ns=mtime_ns))
            root.add_child(branch)
            root.add_child(prefix_sibling)
            return root, branch, prefix_sibling

        remote_a, _, _ = add_tree("pair-a")
        local_a, selected_branch, unrelated_branch = add_tree("pair-a")
        remote_b, _, _ = add_tree("pair-b")
        local_b, _, _ = add_tree("pair-b")
        self.model_builder.set_remote_files([remote_a, remote_b])
        self.model_builder.set_local_files([local_a, local_b])
        before = self.model_builder.build_model()
        root_a_id = ModelFile.build_file_id("release", "pair-a")
        root_a = before.get_file(root_a_id)
        branch_a = next(child for child in root_a.get_children() if child.name == "branch")
        nested_a = next(child for child in branch_a.get_children() if child.name == "nested")
        target_id = ModelFile.build_file_id(
            os.path.join("release", "branch", "nested", "deleted.bin"), "pair-a",
        )
        selected_leaf = next(
            child for child in nested_a.get_children() if child.name == "deleted.bin"
        )
        self.assertEqual(target_id, selected_leaf.file_id)
        original_local = local_a.to_dict()
        invalidation_diagnostics = PerformanceDiagnosticsCollector(lambda: True)
        self.model_builder.set_performance_diagnostics(invalidation_diagnostics)

        original_iter_children = SystemFile.iter_children

        def reject_unrelated_tree(source):
            if source is unrelated_branch:
                raise AssertionError("delete traversal entered sibling-prefix subtree")
            return original_iter_children(source)

        with patch.object(SystemFile, "iter_children", reject_unrelated_tree):
            self.model_builder.confirm_local_deletions({target_id})

        after = self.model_builder.build_model()
        root_a_after = after.get_file(root_a_id)
        branch = next(child for child in root_a_after.get_children() if child.name == "branch")
        nested = next(child for child in branch.get_children() if child.name == "nested")
        children = {child.name: child for child in nested.get_children()}
        self.assertFalse(children["deleted.bin"].local_present)
        self.assertTrue(children["keep.bin"].local_present)
        self.assertEqual(200, nested.local_size)
        self.assertEqual(250, branch.local_size)
        self.assertEqual(350, root_a_after.local_size)
        prefix = next(child for child in root_a_after.get_children() if child.name == "branch-copy")
        self.assertTrue(prefix.get_children()[0].local_present)
        pair_b_root = after.get_file(ModelFile.build_file_id("release", "pair-b"))
        pair_b_branch = next(child for child in pair_b_root.get_children() if child.name == "branch")
        pair_b_nested = next(child for child in pair_b_branch.get_children() if child.name == "nested")
        self.assertTrue(pair_b_nested.get_children()[0].local_present)
        self.assertEqual(original_local, local_a.to_dict())
        self.assertEqual(
            1,
            invalidation_diagnostics.snapshot()["counters"][
                MODEL_BUILDER_INVALIDATION_CONFIRMED_LOCAL_DELETIONS
            ],
        )

    def test_active_transfer_delta_accepts_active_scan_only_change_for_known_root(self):
        self.model_builder.set_remote_files([SystemFile("active.bin", 100, False)])
        live_model = self.model_builder.build_model()
        active = SystemFile("active.bin", 25, False)
        self.model_builder.set_active_files([active])

        self.assertEqual(
            {"active.bin"},
            self.model_builder.active_transfer_delta_file_ids(live_model.get_file_ids()),
        )

    def test_active_scan_inherits_unique_scoped_status_identity(self):
        remote = SystemFile("active.bin", 100, False)
        remote.path_pair_id = "pair-a"
        self.model_builder.set_remote_files([remote])
        live_model = self.model_builder.build_model()
        status = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING,
            "active.bin", "",
        )
        status.path_pair_id = "pair-a"
        self.model_builder.set_lftp_statuses([status])
        active = SystemFile("active.bin", 25, False)
        self.model_builder.set_active_files([active])

        scoped_id = ModelFile.build_file_id("active.bin", "pair-a")
        self.assertEqual({scoped_id}, self.model_builder.active_transfer_delta_file_ids(
            live_model.get_file_ids(),
        ))

        # Re-establish a cached baseline, then prove that status disappearance
        # is never treated as partial-root removal authority.
        self.model_builder.build_model()
        self.model_builder.set_lftp_statuses([])
        self.assertIsNone(self.model_builder.active_transfer_delta_file_ids(live_model.get_file_ids()))

    def test_active_transfer_delta_uses_scoped_identity_not_same_basename_pair(self):
        first = SystemFile("release.bin", 100, False)
        first.path_pair_id = "first"
        second = SystemFile("release.bin", 200, False)
        second.path_pair_id = "second"
        self.model_builder.set_remote_files([first, second])
        live_model = self.model_builder.build_model()
        status = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "release.bin", "",
        )
        status.path_pair_id = "second"
        status.total_transfer_state = LftpJobStatus.TransferState(50, 200, 25, 10, 15)
        self.model_builder.set_lftp_statuses([status])

        second_id = ModelFile.build_file_id("release.bin", "second")
        self.assertEqual({second_id}, self.model_builder.active_transfer_delta_file_ids(
            live_model.get_file_ids(),
        ))
        self.assertEqual({second_id}, self.model_builder.build_active_transfer_roots(
            {second_id},
        ).model.get_file_ids())

    def test_active_transfer_delta_accepts_stopped_input_but_falls_back_for_scan_change(self):
        self.model_builder.set_remote_files([SystemFile("root.bin", 100, False)])
        live_model = self.model_builder.build_model()
        status = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "root.bin", "",
        )
        self.model_builder.set_lftp_statuses([status])
        self.model_builder.set_stopped_files({"root.bin"})
        self.assertEqual(
            {"root.bin"},
            self.model_builder.active_transfer_delta_file_ids(live_model.get_file_ids()),
        )

        self.model_builder.build_model()
        running = LftpJobStatus(
            2, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "root.bin", "",
        )
        self.model_builder.set_lftp_statuses([running])
        self.model_builder.set_remote_files([SystemFile("root.bin", 101, False)])
        self.assertIsNone(self.model_builder.active_transfer_delta_file_ids(live_model.get_file_ids()))

    def test_active_transfer_delta_adoption_does_not_mask_later_full_reconciliation(self):
        self.model_builder.set_remote_files([SystemFile("root.bin", 100, False)])
        live_model = self.model_builder.build_model()
        status = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "root.bin", "",
        )
        status.total_transfer_state = LftpJobStatus.TransferState(20, 100, 20, 10, 8)
        self.model_builder.set_lftp_statuses([status])
        partial = self.model_builder.build_active_transfer_roots({"root.bin"})
        live_model.update_file(partial.model.get_file("root.bin"))
        self.assertTrue(self.model_builder.authorize_active_transfer_delta(
            live_model.get_file_ids(), {"root.bin"}, partial,
        ))
        self.model_builder.adopt_active_transfer_delta(live_model, {"root.bin"}, partial)

        self.model_builder.set_remote_files([SystemFile("root.bin", 101, False)])
        self.assertTrue(self.model_builder.has_changes())
        self.assertEqual(101, self.model_builder.build_model().get_file("root.bin").remote_size)

    def test_active_transfer_delta_combines_changed_status_and_active_roots(self):
        self.model_builder.set_remote_files([
            SystemFile("first.bin", 100, False),
            SystemFile("second.bin", 100, False),
        ])
        live_model = self.model_builder.build_model()
        status = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "first.bin", "",
        )
        self.model_builder.set_lftp_statuses([status])
        self.model_builder.set_active_files([SystemFile("second.bin", 10, False)])

        self.assertEqual(
            {"first.bin", "second.bin"},
            self.model_builder.active_transfer_delta_file_ids(live_model.get_file_ids()),
        )

    def test_active_transfer_delta_rejects_legacy_extraction_name_ambiguity(self):
        first = SystemFile("release.bin", 100, False)
        first.path_pair_id = "first"
        second = SystemFile("release.bin", 100, False)
        second.path_pair_id = "second"
        self.model_builder.set_remote_files([first, second])
        self.model_builder.set_extracted_files({"release.bin"})
        live_model = self.model_builder.build_model()
        self.assertNotEqual(ModelFile.State.EXTRACTED, live_model.get_file(
            ModelFile.build_file_id("release.bin", "first"),
        ).state)
        status = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "release.bin", "",
        )
        status.path_pair_id = "first"
        self.model_builder.set_lftp_statuses([status])

        self.assertIsNone(self.model_builder.active_transfer_delta_file_ids(live_model.get_file_ids()))
        diagnostics = self.model_builder.active_transfer_delta_diagnostics()
        self.assertEqual(["status", "ambiguity"], diagnostics["rejection_categories"])
        self.assertEqual("ambiguous_global_visibility", diagnostics["selector_failure"])
        self.assertNotIn("release.bin", str(diagnostics["rejection_categories"]))

    def test_active_transfer_delta_diagnostics_ignores_unrelated_extraction_marker(self):
        self.model_builder.set_remote_files([SystemFile("active.bin", 100, False)])
        self.model_builder.set_extracted_files({"unrelated-private.bin"})
        live_model = self.model_builder.build_model()
        status = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "")
        self.model_builder.set_lftp_statuses([status])

        self.assertEqual({"active.bin"}, self.model_builder.active_transfer_delta_file_ids(
            live_model.get_file_ids(),
        ))
        self.assertNotIn("ambiguity", self.model_builder.active_transfer_delta_diagnostics()[
            "rejection_categories"
        ])

    def test_active_transfer_delta_same_tick_unrelated_marker_rejects_without_ambiguity(self):
        self.model_builder.set_remote_files([SystemFile("active.bin", 100, False)])
        live_model = self.model_builder.build_model()
        self.model_builder.set_extracted_files({"unrelated-private.bin"})
        status = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "")
        self.model_builder.set_lftp_statuses([status])

        self.assertIsNone(self.model_builder.active_transfer_delta_file_ids(live_model.get_file_ids()))
        categories = self.model_builder.active_transfer_delta_diagnostics()["rejection_categories"]
        self.assertIn("status", categories)
        self.assertNotIn("ambiguity", categories)
        self.assertEqual(
            "invalid_invalidation_scope",
            self.model_builder.active_transfer_delta_diagnostics()["selector_failure"],
        )

    def test_active_delta_selector_failure_clears_at_finalization_boundaries(self):
        marker_name = "_ModelBuilder__active_transfer_delta_selector_failure"
        self.model_builder.set_remote_files([SystemFile("root.bin", 100, False)])
        self.model_builder.build_model()

        setattr(self.model_builder, marker_name, "unknown_root")
        self.model_builder.request_rebuild()
        self.model_builder.build_model()
        self.assertIsNone(self.model_builder.active_transfer_delta_diagnostics()["selector_failure"])

        setattr(self.model_builder, marker_name, "unknown_root")
        self.model_builder.clear()
        self.assertIsNone(self.model_builder.active_transfer_delta_diagnostics()["selector_failure"])

    def test_active_delta_selector_failure_clears_after_delta_adoption(self):
        marker_name = "_ModelBuilder__active_transfer_delta_selector_failure"
        self.model_builder.set_remote_files([SystemFile("root.bin", 100, False)])
        live_model = self.model_builder.build_model()
        status = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "root.bin", "")
        self.model_builder.set_lftp_statuses([status])
        root_ids = self.model_builder.active_transfer_delta_file_ids(live_model.get_file_ids())
        assert root_ids is not None
        partial = self.model_builder.build_active_transfer_roots(root_ids)

        setattr(self.model_builder, marker_name, "unknown_root")
        self.model_builder.adopt_active_transfer_delta(live_model, root_ids, partial)

        self.assertIsNone(self.model_builder.active_transfer_delta_diagnostics()["selector_failure"])

    def test_active_transfer_delta_selector_does_not_walk_effective_source_maps(self):
        self.model_builder.set_remote_files([SystemFile("root.bin", 100, False)])
        live_model = self.model_builder.build_model()
        status = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "root.bin", "",
        )
        self.model_builder.set_lftp_statuses([status])
        with patch.object(
                self.model_builder,
                "_ModelBuilder__build_effective_local_files",
                side_effect=AssertionError("selector must not walk source maps"),
        ):
            self.assertEqual({"root.bin"}, self.model_builder.active_transfer_delta_file_ids(
                lambda file_id: file_id == "root.bin",
            ))

    def test_active_transfer_delta_rejects_legacy_extraction_ambiguity_with_status_only_root(self):
        self.model_builder.set_remote_files([SystemFile("release.bin", 100, False)])
        self.model_builder.set_extracted_files({"release.bin"})
        first = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "release.bin", "",
        )
        second = LftpJobStatus(
            2, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "release.bin", "",
        )
        second.path_pair_id = "other"
        self.model_builder.set_lftp_statuses([first, second])
        live_model = self.model_builder.build_model()
        changed_first = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "release.bin", "",
        )
        changed_first.total_transfer_state = LftpJobStatus.TransferState(25, 100, 25, 10, 8)
        self.model_builder.set_lftp_statuses([changed_first, second])

        self.assertIsNone(self.model_builder.active_transfer_delta_file_ids(
            lambda file_id: file_id in live_model.get_file_ids(),
        ))

    def test_active_transfer_delta_rejects_legacy_extraction_ambiguity_with_active_only_root(self):
        selected = SystemFile("release.bin", 100, False)
        selected.path_pair_id = "selected"
        self.model_builder.set_remote_files([selected])
        self.model_builder.set_extracted_files({"release.bin"})
        active_only = SystemFile("release.bin", 10, False)
        active_only.path_pair_id = "active-only"
        self.model_builder.set_active_files([active_only])
        live_model = self.model_builder.build_model()
        status = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "release.bin", "",
        )
        status.path_pair_id = "selected"
        status.total_transfer_state = LftpJobStatus.TransferState(25, 100, 25, 10, 8)
        self.model_builder.set_lftp_statuses([status])

        self.assertIsNone(self.model_builder.active_transfer_delta_file_ids(
            lambda file_id: file_id == ModelFile.build_file_id("release.bin", "selected"),
        ))

    def test_active_transfer_delta_commits_recent_snapshot_for_later_status_absence(self):
        self.model_builder.set_remote_files([SystemFile("root.bin", 100, False)])
        self.model_builder.set_local_files([SystemFile("root.bin", 20, False, is_staging=True)])
        live_model = self.model_builder.build_model()
        status = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "root.bin", "",
        )
        status.total_transfer_state = LftpJobStatus.TransferState(65, 100, 65, 10, 4)
        self.model_builder.set_lftp_statuses([status])
        partial = self.model_builder.build_active_transfer_roots({"root.bin"})
        self.assertTrue(self.model_builder.authorize_active_transfer_delta(
            live_model.get_file_ids(), {"root.bin"}, partial,
        ))
        live_model.update_file(partial.model.get_file("root.bin"))
        self.model_builder.adopt_active_transfer_delta(live_model, {"root.bin"}, partial)

        self.assertEqual(65, self.model_builder._ModelBuilder__recent_live_transfer_snapshots[
            "root.bin"
        ].size_local)
        self.model_builder.set_lftp_statuses([])
        reconciled = self.model_builder.build_model()
        self.assertEqual(65, reconciled.get_file("root.bin").transferred_size)

    def test_active_transfer_delta_authorization_rejection_leaves_live_model_untouched(self):
        self.model_builder.set_remote_files([SystemFile("root.bin", 100, False)])
        live_model = self.model_builder.build_model()
        before_version = live_model.version
        status = LftpJobStatus(
            1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "root.bin", "",
        )
        self.model_builder.set_lftp_statuses([status])
        partial = self.model_builder.build_active_transfer_roots({"root.bin"})
        self.model_builder.set_remote_files([SystemFile("root.bin", 101, False)])

        self.assertFalse(self.model_builder.authorize_active_transfer_delta(
            live_model.get_file_ids(), {"root.bin"}, partial,
        ))
        self.assertEqual(before_version, live_model.version)
        self.assertTrue(self.model_builder.has_changes())

    def test_build_model_suppresses_temp_model_logs_without_mutating_shared_dummy_logger(self):
        root_logger = logging.getLogger()
        root_level = root_logger.level
        dummy_logger = logging.getLogger("dummy")
        dummy_model_logger = logging.getLogger("dummy.Model")
        real_model_builder_logger = self.model_builder.logger
        original_propagate = dummy_logger.propagate
        original_model_propagate = dummy_model_logger.propagate
        original_real_propagate = real_model_builder_logger.propagate
        captured_records = []

        class CaptureHandler(logging.Handler):
            def emit(self, record):
                captured_records.append(record)

        handler = CaptureHandler()
        root_logger.addHandler(handler)
        root_logger.setLevel(logging.DEBUG)
        dummy_logger.propagate = True
        dummy_model_logger.propagate = True
        try:
            self.model_builder.clear()
            self.model_builder.set_remote_files([SystemFile("a", 0, False)])
            self.model_builder.build_model()
            dummy_propagate = dummy_logger.propagate
            dummy_model_propagate = dummy_model_logger.propagate
            real_model_builder_propagate = real_model_builder_logger.propagate
        finally:
            root_logger.removeHandler(handler)
            root_logger.setLevel(root_level)
            dummy_logger.propagate = original_propagate
            dummy_model_logger.propagate = original_model_propagate

        self.assertTrue(dummy_propagate)
        self.assertTrue(dummy_model_propagate)
        self.assertEqual(original_real_propagate, real_model_builder_propagate)
        self.assertFalse(any(record.name.startswith("dummy.Model") for record in captured_records))

    def test_presence_signals_distinguish_zero_byte_files_and_empty_remote_trees(self):
        remote_zero = SystemFile("zero.bin", 0, False)
        self.model_builder.set_remote_files([remote_zero])
        model = self.model_builder.build_model()
        zero_file = model.get_file("zero.bin")
        self.assertTrue(zero_file.remote_present)
        self.assertFalse(zero_file.local_present)
        self.assertTrue(zero_file.remote_has_transferable_content)

        self.model_builder.clear()
        empty_remote_dir = SystemFile("empty", 0, True)
        self.model_builder.set_remote_files([empty_remote_dir])
        empty_model = self.model_builder.build_model()
        self.assertEqual(set(), empty_model.get_file_names())

        self.model_builder.clear()
        remote_tree = SystemFile("tree", 0, True)
        remote_tree.add_child(SystemFile("zero.bin", 0, False))
        self.model_builder.set_remote_files([remote_tree])
        tree_model = self.model_builder.build_model()
        tree = tree_model.get_file("tree")
        self.assertTrue(tree.remote_present)
        self.assertTrue(tree.remote_has_transferable_content)
        self.assertTrue(tree.get_children()[0].remote_has_transferable_content)
        self.assertEqual(2, tree_model.tree_file_count)

    def test_private_reconciliation_renders_only_publish_through_the_live_model(self):
        remote = []
        for pair_id, size in (("pair-a", 5), ("pair-b", 7)):
            root = SystemFile("same-name", size, True)
            root.path_pair_id = pair_id
            root.add_child(SystemFile("leaf.bin", size, False))
            remote.append(root)

        standalone = ModelBuilder()
        standalone.set_remote_files(remote)
        expected = standalone.build_model()
        builder = ModelBuilder(publish_rendered_roots=False)
        builder.set_remote_files(remote)
        candidate = builder.build_model()
        root_ids = [file.file_id for file in expected.iter_files()]
        self.assertEqual(root_ids, [file.file_id for file in candidate.iter_files()])
        self.assertEqual(expected.version, candidate.version)
        self.assertEqual(expected.tree_file_count, candidate.tree_file_count)
        live = Model()
        for file_id in root_ids:
            root = candidate.get_file(file_id)
            self.assertEqual(expected.get_file(file_id), root)
            self.assertIsNotNone(expected.published_file(file_id))
            self.assertIsNone(candidate.published_file(file_id))
            self.assertEqual(expected.scope_version(root.path_pair_id), candidate.scope_version(root.path_pair_id))
            live.add_file(root)
            self.assertEqual(root.remote_size, live.published_file(file_id).remote_size)

        selected = ModelFile.build_file_id(remote[-1].name, remote[-1].path_pair_id)
        partial = builder.build_progressive_roots([], [remote[-1]], set())
        self.assertEqual(candidate.get_file(selected), partial.get_file(selected))
        self.assertIsNone(partial.published_file(selected))
        builder.adopt_applied_model(candidate, live)
        self.assertIs(live, builder.build_model())

    def test_adopt_applied_model_reuses_live_model_for_unchanged_partial_roots(self):
        self.model_builder.set_remote_files([
            SystemFile("updated-root", 10, False),
            SystemFile("unchanged-root", 20, False),
        ])
        built_model = self.model_builder.build_model()
        live_model = Model()

        self.model_builder.adopt_applied_model(built_model, live_model)

        self.assertIs(live_model, self.model_builder.build_model())
        self.assertFalse(self.model_builder.has_changes())

    def test_adopt_applied_model_does_not_mask_post_build_invalidation(self):
        self.model_builder.set_remote_files([SystemFile("root", 10, False)])
        built_model = self.model_builder.build_model()
        self.model_builder.set_remote_files([SystemFile("root", 11, False)])
        live_model = Model()

        self.model_builder.adopt_applied_model(built_model, live_model)

        rebuilt_model = self.model_builder.build_model()
        self.assertIsNot(live_model, rebuilt_model)
        self.assertEqual(11, rebuilt_model.get_file("root").remote_size)

    def test_adopt_applied_model_accepts_explicitly_applied_side_effect(self):
        self.model_builder.set_remote_files([SystemFile("root", 10, False)])
        built_model = self.model_builder.build_model()
        downloaded_token = self.model_builder.set_downloaded_files({"root"})
        self.assertTrue(self.model_builder.invalidation_token_matches_file(
            downloaded_token, "root",
        ))
        live_model = Model()
        applied_file = built_model.get_file("root")
        applied_file.state = ModelFile.State.DOWNLOADED
        live_model.add_file(applied_file)

        self.model_builder.adopt_applied_model(
            built_model,
            live_model,
            {downloaded_token},
        )

        self.assertIs(live_model, self.model_builder.build_model())
        self.assertFalse(self.model_builder.has_changes())

    def test_adopt_applied_model_preserves_unacknowledged_invalidation(self):
        self.model_builder.set_remote_files([SystemFile("root", 10, False)])
        built_model = self.model_builder.build_model()
        self.model_builder.set_downloaded_files({"root"})
        self.model_builder.set_remote_files([SystemFile("root", 11, False)])
        live_model = Model()

        self.model_builder.adopt_applied_model(
            built_model,
            live_model,
            set(),
        )

        rebuilt_model = self.model_builder.build_model()
        self.assertIsNot(live_model, rebuilt_model)
        self.assertEqual(11, rebuilt_model.get_file("root").remote_size)

    def test_adopt_applied_model_does_not_merge_same_category_downloaded_events(self):
        self.model_builder.set_remote_files([
            SystemFile("first", 10, False),
            SystemFile("second", 10, False),
        ])
        built_model = self.model_builder.build_model()
        self.model_builder.set_downloaded_files({"first"})
        second_token = self.model_builder.set_downloaded_files({"first", "second"})
        live_model = Model()
        applied_file = built_model.get_file("second")
        applied_file.state = ModelFile.State.DOWNLOADED
        live_model.add_file(applied_file)

        self.model_builder.adopt_applied_model(
            built_model,
            live_model,
            {second_token},
        )

        rebuilt_model = self.model_builder.build_model()
        self.assertIsNot(live_model, rebuilt_model)
        self.assertEqual(ModelFile.State.DELETED, rebuilt_model.get_file("first").state)
        self.assertEqual(ModelFile.State.DELETED, rebuilt_model.get_file("second").state)

    def test_adopt_applied_model_does_not_merge_same_category_move_failure_events(self):
        self.model_builder.set_remote_files([
            SystemFile("first", 10, False),
            SystemFile("second", 10, False),
        ])
        built_model = self.model_builder.build_model()
        self.model_builder.set_move_failed_files({"first"})
        second_token = self.model_builder.set_move_failed_files({"first", "second"})
        live_model = Model()
        applied_file = built_model.get_file("second")
        applied_file.state = ModelFile.State.MOVE_FAILED
        live_model.add_file(applied_file)

        self.model_builder.adopt_applied_model(
            built_model,
            live_model,
            {second_token},
        )

        rebuilt_model = self.model_builder.build_model()
        self.assertIsNot(live_model, rebuilt_model)
        self.assertEqual(ModelFile.State.MOVE_FAILED, rebuilt_model.get_file("first").state)
        self.assertEqual(ModelFile.State.MOVE_FAILED, rebuilt_model.get_file("second").state)

    def test_invalidation_token_requires_exact_single_file_event(self):
        self.model_builder.set_remote_files([
            SystemFile("first", 10, False),
            SystemFile("second", 10, False),
        ])
        self.model_builder.build_model()
        downloaded_token = self.model_builder.set_downloaded_files({"first", "second"})
        move_failed_token = self.model_builder.set_move_failed_files({"first", "second"})

        self.assertFalse(self.model_builder.invalidation_token_matches_file(
            downloaded_token, "second",
        ))
        self.assertFalse(self.model_builder.invalidation_token_matches_file(
            move_failed_token, "second",
        ))

    def test_equal_remote_scan_preserves_shared_system_tree_and_cached_model(self):
        retained_root = SystemFile("root", 10, True)
        retained_root.add_child(SystemFile("child.bin", 10, False))
        self.model_builder.set_remote_files([retained_root])
        built_model = self.model_builder.build_model()
        live_model = Model()
        self.model_builder.adopt_applied_model(built_model, live_model)

        equal_root = SystemFile("root", 10, True)
        equal_root.add_child(SystemFile("child.bin", 10, False))
        self.model_builder.set_remote_files([equal_root])

        self.assertIs(retained_root, self.model_builder._ModelBuilder__remote_files_by_pair[None]["root"])
        self.assertIs(live_model, self.model_builder.build_model())

    def test_equal_local_scan_preserves_shared_system_tree_and_cached_model(self):
        retained_file = SystemFile("local.bin", 10, False)
        self.model_builder.set_local_files([retained_file])
        built_model = self.model_builder.build_model()
        live_model = Model()
        self.model_builder.adopt_applied_model(built_model, live_model)

        self.model_builder.set_local_files([SystemFile("local.bin", 10, False)])

        self.assertIs(retained_file, self.model_builder._ModelBuilder__local_files_by_pair[None]["local.bin"])
        self.assertIs(live_model, self.model_builder.build_model())

    def test_local_only_presence_includes_empty_local_files(self):
        local_empty = SystemFile("empty.bin", 0, False)
        self.model_builder.set_local_files([local_empty])
        model = self.model_builder.build_model()
        local_file = model.get_file("empty.bin")
        self.assertFalse(local_file.remote_present)
        self.assertTrue(local_file.local_present)
        self.assertFalse(local_file.remote_has_transferable_content)

    def test_local_only_presence_preserves_downloaded_and_extracted_history(self):
        local_file = SystemFile("archive.zip", 24, False)
        self.model_builder.set_local_files([local_file])
        self.model_builder.set_downloaded_files({"archive.zip"})
        self.model_builder.set_downloaded_timestamps({"archive.zip": 1760000123.0})
        self.model_builder.set_extracted_files({"archive.zip"})

        model = self.model_builder.build_model()
        file = model.get_file("archive.zip")
        self.assertEqual(ModelFile.State.EXTRACTED, file.state)
        self.assertEqual(1760000123.0, file.downloaded_timestamp.timestamp())
        self.assertFalse(file.remote_present)
        self.assertTrue(file.local_present)
        self.assertFalse(file.remote_has_transferable_content)

    def test_v086_fixture_markers_reconcile_remote_empty_local_matrix(self):
        fixture_path = Path(__file__).parents[2] / "fixtures" / "upgrade_v086_ff2a" / "controller.persist"
        persisted = json.loads(fixture_path.read_text(encoding="utf-8"))
        downloaded = set(persisted["downloaded"])
        extracted = set(persisted["extracted"])

        # A migrated local file remains visible and retains its historical
        # extracted state when the remote scan is empty.
        local = SystemFile("nonarchive.txt", 0, False)
        self.model_builder.set_remote_files([])
        self.model_builder.set_local_files([local])
        self.model_builder.set_downloaded_files(downloaded)
        self.model_builder.set_extracted_files(extracted)
        model = self.model_builder.build_model()
        local_file = model.get_file("nonarchive.txt")
        self.assertTrue(local_file.local_present)
        self.assertFalse(local_file.remote_present)
        self.assertFalse(local_file.remote_has_transferable_content)
        self.assertEqual(ModelFile.State.DOWNLOADED, local_file.state)

        # With no local counterpart, an empty remote snapshot contributes no
        # rows; stale marker pruning is performed by the healthy updater lane.
        self.model_builder.clear()
        self.model_builder.set_remote_files([])
        self.model_builder.set_local_files([])
        self.model_builder.set_downloaded_files(downloaded)
        self.model_builder.set_extracted_files(extracted)
        self.assertEqual(set(), self.model_builder.build_model().get_file_names())

        # A zero-byte remote file is still transferable content and remains
        # visible after migration.
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("zero-byte.bin", 0, False)])
        zero_file = self.model_builder.build_model().get_file("zero-byte.bin")
        self.assertTrue(zero_file.remote_present)
        self.assertTrue(zero_file.remote_has_transferable_content)

    def test_move_failed_overlay_is_canonical_pair_scoped_and_last(self):
        movies = SystemFile("same.mkv", 100, False)
        movies.path_pair_id = "movies"
        tv = SystemFile("same.mkv", 100, False)
        tv.path_pair_id = "tv"
        movies_id = ModelFile.build_file_id("same.mkv", "movies")
        tv_id = ModelFile.build_file_id("same.mkv", "tv")
        self.model_builder.set_local_files([movies, tv])
        self.model_builder.set_downloaded_files({movies_id, tv_id})
        self.model_builder.set_extracted_files({movies_id, tv_id})
        self.model_builder.set_move_failed_files({movies_id})

        model = self.model_builder.build_model()

        self.assertEqual(ModelFile.State.MOVE_FAILED, model.get_file(movies_id).state)
        self.assertEqual(ModelFile.State.EXTRACTED, model.get_file(tv_id).state)

    def test_downloaded_timestamps_are_exactly_path_pair_scoped(self):
        files = []
        timestamps = {}
        for index, pair_id in enumerate(("movies", "tv", "anime"), start=1):
            file = SystemFile("same.mkv", 100, False)
            file.path_pair_id = pair_id
            files.append(file)
            timestamps[ModelFile.build_file_id("same.mkv", pair_id)] = 1760000000.0 + index * 100

        self.model_builder.set_local_files(files)
        self.model_builder.set_downloaded_files(set(timestamps))
        self.model_builder.set_downloaded_timestamps(timestamps)
        model = self.model_builder.build_model()

        for index, pair_id in enumerate(("movies", "tv", "anime"), start=1):
            file = model.get_file(ModelFile.build_file_id("same.mkv", pair_id))
            self.assertEqual(1760000000.0 + index * 100, file.downloaded_timestamp.timestamp())

    def test_unrepresentable_downloaded_timestamp_is_treated_as_unknown(self):
        local = SystemFile("huge.mkv", 100, False)
        self.model_builder.set_local_files([local])
        self.model_builder.set_downloaded_files({"huge.mkv"})
        self.model_builder.set_downloaded_timestamps({"huge.mkv": 1e20})

        file = self.model_builder.build_model().get_file("huge.mkv")

        self.assertIsNone(file.downloaded_timestamp)

    def test_bare_markers_are_deferred_for_duplicate_path_pair_names(self):
        movies = SystemFile("same.mkv", 100, False)
        movies.path_pair_id = "movies"
        tv = SystemFile("same.mkv", 100, False)
        tv.path_pair_id = "tv"
        persisted_marker = {"same.mkv"}

        # The updater must not pass an ambiguous bare name into ModelBuilder,
        # where name-based matching would otherwise apply it to both pairs.
        filtered_marker = model_marker_ids(
            persisted_marker,
            {"movies", "tv"},
        )
        self.assertEqual(set(), filtered_marker)
        self.assertEqual({"same.mkv"}, persisted_marker)

        self.model_builder.set_remote_files([movies, tv])
        self.model_builder.set_downloaded_files(filtered_marker)
        self.model_builder.set_extracted_files(filtered_marker)
        self.model_builder.set_final_move_succeeded_files(filtered_marker)
        model = self.model_builder.build_model()

        self.assertEqual(ModelFile.State.DEFAULT, model.get_file(ModelFile.build_file_id("same.mkv", "movies")).state)
        self.assertEqual(ModelFile.State.DEFAULT, model.get_file(ModelFile.build_file_id("same.mkv", "tv")).state)
        self.assertFalse(model.get_file(ModelFile.build_file_id("same.mkv", "movies")).final_move_succeeded)
        self.assertFalse(model.get_file(ModelFile.build_file_id("same.mkv", "tv")).final_move_succeeded)

    def test_raw_runtime_markers_cannot_overlay_scoped_pairs_after_rebuild(self):
        movies = SystemFile("same.mkv", 100, False)
        movies.path_pair_id = "movies"
        tv = SystemFile("same.mkv", 100, False)
        tv.path_pair_id = "tv"
        movies_id = ModelFile.build_file_id("same.mkv", "movies")
        tv_id = ModelFile.build_file_id("same.mkv", "tv")

        self.model_builder.set_remote_files([movies, tv])
        self.model_builder.set_downloaded_files(set())
        self.model_builder.set_extracted_files(set())
        self.model_builder.set_final_move_succeeded_files(set())
        self.model_builder.build_model()

        # Simulate a runtime raw setter bypassing updater-side normalization.
        raw_marker = {"same.mkv"}
        self.model_builder.set_downloaded_files(raw_marker)
        self.model_builder.set_extracted_files(raw_marker)
        self.model_builder.set_final_move_succeeded_files(raw_marker)
        self.model_builder.request_rebuild()
        rebuilt = self.model_builder.build_model()

        self.assertEqual(ModelFile.State.DEFAULT, rebuilt.get_file(movies_id).state)
        self.assertEqual(ModelFile.State.DEFAULT, rebuilt.get_file(tv_id).state)
        self.assertFalse(rebuilt.get_file(movies_id).final_move_succeeded)
        self.assertFalse(rebuilt.get_file(tv_id).final_move_succeeded)
        self.assertEqual(raw_marker, self.model_builder._ModelBuilder__downloaded_files)
        self.assertEqual(raw_marker, self.model_builder._ModelBuilder__extracted_files)
        self.assertEqual(raw_marker, self.model_builder._ModelBuilder__final_move_succeeded_files)

    def test_move_failed_overlay_survives_remote_absence_and_rebuild(self):
        local = SystemFile("movie.mkv", 100, False)
        self.model_builder.set_local_files([local])
        self.model_builder.set_move_failed_files({"movie.mkv"})

        first = self.model_builder.build_model()
        self.model_builder.request_rebuild()
        second = self.model_builder.build_model()

        self.assertEqual(ModelFile.State.MOVE_FAILED, first.get_file("movie.mkv").state)
        self.assertEqual(ModelFile.State.MOVE_FAILED, second.get_file("movie.mkv").state)

    def __build_test_model_children_tree_1(self) -> Model:
        """Build a test model for children testing"""
        self.model_builder.clear()

        r_a = SystemFile("a", 1024, True)
        r_aa = SystemFile("aa", 512, False)
        r_a.add_child(r_aa)
        r_ab = SystemFile("ab", 512, False)
        r_a.add_child(r_ab)
        r_b = SystemFile("b", 3090, True)
        r_ba = SystemFile("ba", 2048, True)
        r_b.add_child(r_ba)
        r_baa = SystemFile("baa", 2048, False)
        r_ba.add_child(r_baa)
        r_bb = SystemFile("bb", 42, True)  # only in remote
        r_b.add_child(r_bb)
        r_bba = SystemFile("bba", 42, False)  # only in remote
        r_bb.add_child(r_bba)
        r_bd = SystemFile("bd", 1000, False)
        r_b.add_child(r_bd)
        r_c = SystemFile("c", 1234, False)  # only in remote
        r_d = SystemFile("d", 5678, True)  # only in remote
        r_da = SystemFile("da", 5678, False)  # only in remote
        r_d.add_child(r_da)

        l_a = SystemFile("a", 1024, True)
        l_aa = SystemFile("aa", 512, False)
        l_a.add_child(l_aa)
        l_ab = SystemFile("ab", 512, False)
        l_a.add_child(l_ab)
        l_b = SystemFile("b", 1611, True)
        l_ba = SystemFile("ba", 512, True)
        l_b.add_child(l_ba)
        l_baa = SystemFile("baa", 512, False)
        l_ba.add_child(l_baa)
        l_bc = SystemFile("bc", 99, True)  # only in local
        l_b.add_child(l_bc)
        l_bca = SystemFile("bca", 99, False)  # only in local
        l_bc.add_child(l_bca)
        l_bd = SystemFile("bd", 1000, False)
        l_b.add_child(l_bd)

        s_b = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "b", "")
        s_b.total_transfer_state = LftpJobStatus.TransferState(1611, 3090, 52, 10, 1000)
        s_b.add_active_file_transfer_state("ba/baa", LftpJobStatus.TransferState(512, 2048, 25, 5, 500))
        s_c = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "c", "")
        s_d = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.QUEUED, "d", "")

        self.model_builder.set_remote_files([r_a, r_b, r_c, r_d])
        self.model_builder.set_local_files([l_a, l_b])
        self.model_builder.set_lftp_statuses([s_b, s_c, s_d])
        return self.model_builder.build_model()

    def test_build_file_names(self):
        remote_files = [SystemFile("a", 0, False), SystemFile("b", 0, False)]
        local_files = [SystemFile("b", 0, False), SystemFile("c", 0, False)]
        statuses = [LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "b", ""),
                    LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "d", "")]
        self.model_builder.set_remote_files(remote_files)
        self.model_builder.set_local_files(local_files)
        self.model_builder.set_lftp_statuses(statuses)
        model = self.model_builder.build_model()
        self.assertEqual({"a", "b", "c", "d"}, model.get_file_names())

    def test_build_is_dir(self):
        # remote
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 0, False)])
        model = self.model_builder.build_model()
        self.assertEqual(False, model.get_file("a").is_dir)
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 0, True)])
        model = self.model_builder.build_model()
        self.assertEqual(set(), model.get_file_names())

        # local
        self.model_builder.clear()
        self.model_builder.set_local_files([SystemFile("a", 0, False)])
        model = self.model_builder.build_model()
        self.assertEqual(False, model.get_file("a").is_dir)
        self.model_builder.clear()
        self.model_builder.set_local_files([SystemFile("a", 0, True)])
        model = self.model_builder.build_model()
        self.assertEqual(True, model.get_file("a").is_dir)

        # statuses
        self.model_builder.clear()
        self.model_builder.set_lftp_statuses([
            LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "a", "")
        ])
        model = self.model_builder.build_model()
        self.assertEqual(False, model.get_file("a").is_dir)
        self.model_builder.clear()
        self.model_builder.set_lftp_statuses([
            LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.QUEUED, "a", "")
        ])
        model = self.model_builder.build_model()
        self.assertEqual(True, model.get_file("a").is_dir)

        # all three
        self.model_builder.set_remote_files([SystemFile("a", 0, False)])
        self.model_builder.set_local_files([SystemFile("a", 0, False)])
        self.model_builder.set_lftp_statuses([
            LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "a", "")
        ])
        model = self.model_builder.build_model()
        self.assertEqual(False, model.get_file("a").is_dir)
        self.model_builder.set_remote_files([SystemFile("a", 0, True)])
        self.model_builder.set_local_files([SystemFile("a", 0, True)])
        self.model_builder.set_lftp_statuses([
            LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.QUEUED, "a", "")
        ])
        model = self.model_builder.build_model()
        self.assertEqual(True, model.get_file("a").is_dir)

    def test_build_mismatch_is_dir(self):
        """Mismatching is_dir raises error"""
        # remote mismatches
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 0, True)])
        self.model_builder.set_local_files([SystemFile("a", 0, False)])
        self.model_builder.set_lftp_statuses([
            LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "a", "")
        ])
        with self.assertRaises(ModelError) as context:
            self.model_builder.build_model()
        self.assertTrue(str(context.exception).startswith("Mismatch in is_dir"))

        # local mismatches
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 0, False)])
        self.model_builder.set_local_files([SystemFile("a", 0, True)])
        self.model_builder.set_lftp_statuses([
            LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "a", "")
        ])
        with self.assertRaises(ModelError) as context:
            self.model_builder.build_model()
        self.assertTrue(str(context.exception).startswith("Mismatch in is_dir"))

        # status mismatches
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 0, False)])
        self.model_builder.set_local_files([SystemFile("a", 0, False)])
        self.model_builder.set_lftp_statuses([
            LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.QUEUED, "a", "")
        ])
        with self.assertRaises(ModelError) as context:
            self.model_builder.build_model()
        self.assertTrue(str(context.exception).startswith("Mismatch in is_dir"))

        # extracting mismatches
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 0, False)])
        self.model_builder.set_local_files([SystemFile("a", 0, False)])
        self.model_builder.set_extract_statuses([ExtractStatus("a", True, ExtractStatus.State.EXTRACTING)])
        with self.assertRaises(ModelError) as context:
            self.model_builder.build_model()
        self.assertTrue(str(context.exception).startswith("Mismatch in is_dir between file and extract status"))

    def test_mirror_terabyte_header_preserves_canonical_downloading_publication(self):
        pair = {
            "id": "pair-a", "name": "Pair A",
            "remote_path": "/remote", "local_path": "/local",
        }
        output = (
            "jobs -v\n"
            "[0] queue (sftp://user:@localhost)\n"
            "sftp://user:@localhost/remote\n"
            "Queue is running.\n"
            "[1] mirror -c /remote/Archive /local/ -- 24G/1.2T (2%) 8.5 MiB/s\n"
        )
        statuses = LftpJobStatusParser().parse(output)
        annotator = object.__new__(Lftp)
        annotator._Lftp__path_pairs_by_id = {pair["id"]: pair}
        Lftp._Lftp__annotate_status_path_pairs(annotator, statuses)

        remote = SystemFile("Archive", 1_200_000_000_000, True)
        remote.add_child(SystemFile("payload.bin", 1_196_000_000_000, False))
        remote.add_child(SystemFile("complete.bin", 4_000_000_000, False, mtime_ns=1_000_000_000))
        local = SystemFile(
            "Archive", 24_000_000_000, True, is_staging=True, has_staging_origin=True,
        )
        local_child = SystemFile(
            "payload.bin", 20_000_000_000, False,
            is_staging=True, has_staging_origin=True,
        )
        local.add_child(local_child)
        local.add_child(SystemFile(
            "complete.bin", 4_000_000_000, False, mtime_ns=1_000_000_000,
            has_staging_origin=False,
        ))
        for root in (remote, local):
            root.path_pair_id = pair["id"]
            root.path_pair_name = pair["name"]

        # Establish the real builder's transferable/staging admission prerequisites.
        self.assertTrue(remote.is_dir)
        self.assertEqual(2, len(list(remote.iter_children())))
        self.assertTrue(ModelBuilder._ModelBuilder__has_remote_transferable_content(remote))
        self.assertTrue(local.is_dir and local.is_staging and local.has_staging_origin)
        self.assertTrue(local_child.is_staging and local_child.has_staging_origin)
        self.assertFalse(local_child.status_sidecar_ready)
        self.assertFalse(local_child.has_staging_collision)
        self.assertLess(local_child.size, next(remote.iter_children()).size)
        self.model_builder.set_remote_files([remote])
        self.model_builder.set_local_files([local])
        self.model_builder.set_lftp_statuses(statuses)
        canonical_id = ModelFile.build_file_id("Archive", pair["id"])
        self.assertEqual(("complete.bin",),
                         self.model_builder.get_trusted_final_leaf_paths(canonical_id))
        self.assertEqual(4_000_000_000,
                         ModelBuilder._ModelBuilder__trusted_final_leaf_bytes(remote, local))
        model = self.model_builder.build_model()
        canonical = model.get_file(canonical_id)
        self.assertTrue(canonical.remote_present and canonical.local_present)
        self.assertTrue(canonical.remote_has_transferable_content)
        self.assertTrue(canonical.get_children()[0].remote_has_transferable_content)
        self.assertGreater(canonical.transferred_size, 0)
        self.assertFalse(canonical.complete_local_coverage)

        # A T-total must attach the running job to the inventory root, rather
        # than publishing a second status-only row whose name includes totals.
        self.assertEqual(ModelFile.State.DOWNLOADING, canonical.state)
        self.assertEqual("downloading", Controller._model_record_visible_state(canonical))
        self.assertEqual({canonical_id}, model.get_file_ids())
        sse = SerializeModel().model([model.get_file(file_id) for file_id in model.get_file_ids()])
        self.assertIn("event: model-init\n", sse)
        rows = json.loads(next(line[6:] for line in sse.splitlines() if line.startswith("data: ")))
        self.assertEqual(1, len(rows))
        row = rows[0]
        self.assertEqual(canonical_id, row["file_id"])
        self.assertEqual("Archive", row["name"])
        self.assertEqual("Archive", row["full_path"])
        self.assertEqual(pair["id"], row["path_pair_id"])
        self.assertEqual(pair["name"], row["path_pair_name"])
        self.assertEqual("downloading", row["state"])
        self.assertEqual(1_200_000_000_000, row["remote_size"])
        self.assertEqual(24_000_000_000, row["local_size"])
        # The live mirror count is combined with the trusted completed sibling;
        # scanner bytes can lag the current transfer status.
        self.assertEqual(28_000_000_000, row["transferred_size"])
        self.assertEqual(2, row["download_progress"])
        self.assertEqual(8_912_896, row["downloading_speed"])
        self.assertFalse(row["complete_local_coverage"])
        self.assertEqual(2, len(row["children"]))
        children = {child["name"]: child for child in row["children"]}
        self.assertEqual(ModelFile.build_file_id("Archive/payload.bin", pair["id"]),
                         children["payload.bin"]["file_id"])
        self.assertEqual("downloaded", children["complete.bin"]["state"])

        self.assertEqual(1, len(statuses))
        status = statuses[0]
        self.assertEqual("Archive", status.name)
        self.assertEqual(pair["id"], status.path_pair_id)
        self.assertEqual(pair["name"], status.path_pair_name)
        self.assertEqual("/remote/Archive", status.remote_path)
        self.assertEqual("/local/", status.local_path)
        self.assertEqual(LftpJobStatus.Type.MIRROR, status.type)
        self.assertEqual(LftpJobStatus.State.RUNNING, status.state)
        self.assertEqual(LftpJobStatus.TransferState(
            24_000_000_000, 1_200_000_000_000, 2, 8_912_896, None,
        ), status.total_transfer_state)

    def test_build_state(self):
        # Queued
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 0, False)])
        self.model_builder.set_local_files([SystemFile("a", 0, False)])
        self.model_builder.set_lftp_statuses([
            LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "a", "")
        ])
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.QUEUED, model.get_file("a").state)

        # Downloading
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 0, False)])
        self.model_builder.set_local_files([SystemFile("a", 0, False)])
        self.model_builder.set_lftp_statuses([
            LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        ])
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DOWNLOADED, model.get_file("a").state)

        # Downloading - remote only
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 0, False)])
        self.model_builder.set_lftp_statuses([
            LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        ])
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DOWNLOADING, model.get_file("a").state)

        # Default
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 100, False)])
        self.model_builder.set_local_files([SystemFile("a", 0, False)])
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DEFAULT, model.get_file("a").state)

        # Default - local only
        self.model_builder.clear()
        self.model_builder.set_local_files([SystemFile("a", 100, False)])
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DEFAULT, model.get_file("a").state)

        # Downloaded - stays downloaded after the remote file disappears
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 100, False)])
        self.model_builder.set_local_files([SystemFile("a", 50, False)])
        self.model_builder.set_downloaded_files({"a"})
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DEFAULT, model.get_file("a").state)

        self.model_builder.set_remote_files([])
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DOWNLOADED, model.get_file("a").state)
        self.assertIsNone(model.get_file("a").remote_size)

        # Staging-only local file should not be promoted by stale completion markers
        self.model_builder.clear()
        self.model_builder.set_local_files([SystemFile("archive.zip", 100, False, is_staging=True)])
        self.model_builder.set_downloaded_files({"archive.zip"})
        self.model_builder.set_extracted_files({"archive.zip"})
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DEFAULT, model.get_file("archive.zip").state)

        # Downloaded
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 100, False)])
        self.model_builder.set_local_files([SystemFile("a", 100, False)])
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DOWNLOADED, model.get_file("a").state)

        # Deleted
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 100, False)])
        self.model_builder.set_downloaded_files({"a"})
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DELETED, model.get_file("a").state)

        # Deleted but Queued
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 100, False)])
        self.model_builder.set_downloaded_files({"a"})
        self.model_builder.set_lftp_statuses([
            LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "a", "")
        ])
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.QUEUED, model.get_file("a").state)

        # Deleted but Downloading
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 100, False)])
        self.model_builder.set_downloaded_files({"a"})
        self.model_builder.set_lftp_statuses([
            LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        ])
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DOWNLOADING, model.get_file("a").state)

        # Deleted, then partially Downloaded
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 100, False)])
        self.model_builder.set_local_files([SystemFile("a", 50, False)])
        self.model_builder.set_downloaded_files({"a"})
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DEFAULT, model.get_file("a").state)

        # Downloaded, and Extracting
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 100, False)])
        self.model_builder.set_local_files([SystemFile("a", 100, False)])
        self.model_builder.set_extract_statuses([ExtractStatus("a", False, ExtractStatus.State.EXTRACTING)])
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.EXTRACTING, model.get_file("a").state)

        # Local-only, and Extracting
        self.model_builder.clear()
        self.model_builder.set_local_files([SystemFile("a", 100, False)])
        self.model_builder.set_extract_statuses([ExtractStatus("a", False, ExtractStatus.State.EXTRACTING)])
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.EXTRACTING, model.get_file("a").state)

        # Remote-only, and Extracting (unexpected: should fall-back to Default)
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 100, False)])
        self.model_builder.set_extract_statuses([ExtractStatus("a", False, ExtractStatus.State.EXTRACTING)])
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DEFAULT, model.get_file("a").state)

        # Extracting and Downloading/Queued (unexpected: should ignore Extracting)
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 100, False)])
        self.model_builder.set_local_files([SystemFile("a", 50, False)])
        self.model_builder.set_lftp_statuses([
            LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        ])
        self.model_builder.set_extract_statuses([ExtractStatus("a", False, ExtractStatus.State.EXTRACTING)])
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DOWNLOADING, model.get_file("a").state)

        # Extracting and Deleted (unexpected: should ignore Extracting)
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 100, False)])
        self.model_builder.set_downloaded_files({"a"})
        self.model_builder.set_extract_statuses([ExtractStatus("a", False, ExtractStatus.State.EXTRACTING)])
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DELETED, model.get_file("a").state)

        # Downloaded+Extracted, but extracting again
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 100, False)])
        self.model_builder.set_local_files([SystemFile("a", 100, False)])
        self.model_builder.set_downloaded_files({"a"})
        self.model_builder.set_extracted_files({"a"})
        self.model_builder.set_extract_statuses([ExtractStatus("a", False, ExtractStatus.State.EXTRACTING)])
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.EXTRACTING, model.get_file("a").state)

        # Downloaded, and Extracted
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 100, False)])
        self.model_builder.set_local_files([SystemFile("a", 100, False)])
        self.model_builder.set_extracted_files({"a"})
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.EXTRACTED, model.get_file("a").state)

        # Local-only, and Extracted
        self.model_builder.clear()
        self.model_builder.set_local_files([SystemFile("a", 100, False)])
        self.model_builder.set_extracted_files({"a"})
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DEFAULT, model.get_file("a").state)

        # Remote-only, and Extracted
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 100, False)])
        self.model_builder.set_extracted_files({"a"})
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DEFAULT, model.get_file("a").state)

        # Extracted, but Downloading/Queued (possible after deletion)
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 100, False)])
        self.model_builder.set_local_files([SystemFile("a", 50, False)])
        self.model_builder.set_lftp_statuses([
            LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        ])
        self.model_builder.set_extracted_files({"a"})
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DOWNLOADING, model.get_file("a").state)

        # Extracted and Deleted
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 100, False)])
        self.model_builder.set_downloaded_files({"a"})
        self.model_builder.set_extracted_files({"a"})
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DELETED, model.get_file("a").state)

    def test_build_state_keeps_final_root_local_only_file_completed_from_persisted_markers(self):
        self.model_builder.set_local_files([SystemFile("archive.zip", 100, False)])
        self.model_builder.set_downloaded_files({"archive.zip"})
        self.model_builder.set_extracted_files({"archive.zip"})

        model = self.model_builder.build_model()

        self.assertEqual(ModelFile.State.EXTRACTED, model.get_file("archive.zip").state)

    def test_build_state_uses_exact_path_pair_extracted_marker(self):
        local_archive = SystemFile("archive.zip", 100, False)
        local_archive.path_pair_id = "movies"

        self.model_builder.set_local_files([local_archive])
        self.model_builder.set_downloaded_files({
            ModelFile.build_file_id("archive.zip", "movies")
        })
        self.model_builder.set_extracted_files({
            ModelFile.build_file_id("archive.zip", "movies")
        })

        model = self.model_builder.build_model()

        self.assertEqual(
            ModelFile.State.EXTRACTED,
            model.get_file(ModelFile.build_file_id("archive.zip", "movies")).state
        )

    def test_build_state_does_not_promote_duplicate_root_names_from_persisted_extracted_marker(self):
        local_movies = SystemFile("archive.zip", 100, False)
        local_movies.path_pair_id = "movies"
        local_tv = SystemFile("archive.zip", 100, False)
        local_tv.path_pair_id = "tv"

        self.model_builder.set_local_files([local_movies, local_tv])
        self.model_builder.set_downloaded_files({
            ModelFile.build_file_id("archive.zip", "movies"),
            ModelFile.build_file_id("archive.zip", "tv"),
        })
        self.model_builder.set_extracted_files({"archive.zip"})

        model = self.model_builder.build_model()

        self.assertEqual(
            ModelFile.State.DOWNLOADED,
            model.get_file(ModelFile.build_file_id("archive.zip", "movies")).state
        )
        self.assertEqual(
            ModelFile.State.DOWNLOADED,
            model.get_file(ModelFile.build_file_id("archive.zip", "tv")).state
        )

    def test_build_state_keeps_legacy_extracted_marker_deferred_after_root_name_becomes_unique(self):
        local_movies = SystemFile("archive.zip", 100, False)
        local_movies.path_pair_id = "movies"
        local_tv = SystemFile("archive.zip", 100, False)
        local_tv.path_pair_id = "tv"
        movies_id = ModelFile.build_file_id("archive.zip", "movies")
        tv_id = ModelFile.build_file_id("archive.zip", "tv")

        self.model_builder.set_local_files([local_movies, local_tv])
        self.model_builder.set_downloaded_files({movies_id, tv_id})
        self.model_builder.set_extracted_files({"archive.zip"})

        ambiguous_model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DOWNLOADED, ambiguous_model.get_file(movies_id).state)
        self.assertEqual(ModelFile.State.DOWNLOADED, ambiguous_model.get_file(tv_id).state)

        self.model_builder.set_local_files([local_movies])
        unique_model = self.model_builder.build_model()

        # Scoped files never fall back to a bare name, even after the other
        # same-named pair disappears; canonicalization must establish identity.
        self.assertEqual(ModelFile.State.DOWNLOADED, unique_model.get_file(movies_id).state)

    def test_build_state_does_not_promote_after_ambiguous_extracted_marker_is_removed(self):
        local_movies = SystemFile("archive.zip", 100, False)
        local_movies.path_pair_id = "movies"
        local_tv = SystemFile("archive.zip", 100, False)
        local_tv.path_pair_id = "tv"

        self.model_builder.set_local_files([local_movies, local_tv])
        self.model_builder.set_downloaded_files({
            ModelFile.build_file_id("archive.zip", "movies"),
            ModelFile.build_file_id("archive.zip", "tv"),
        })
        self.model_builder.set_extracted_files({"archive.zip"})

        ambiguous_model = self.model_builder.build_model()

        self.assertEqual(
            ModelFile.State.DOWNLOADED,
            ambiguous_model.get_file(ModelFile.build_file_id("archive.zip", "movies")).state
        )
        self.assertEqual(
            ModelFile.State.DOWNLOADED,
            ambiguous_model.get_file(ModelFile.build_file_id("archive.zip", "tv")).state
        )

        self.model_builder.set_local_files([local_movies])
        self.model_builder.set_downloaded_files({ModelFile.build_file_id("archive.zip", "movies")})
        self.model_builder.set_extracted_files(set())

        collapsed_model = self.model_builder.build_model()

        self.assertEqual(
            ModelFile.State.DOWNLOADED,
            collapsed_model.get_file(ModelFile.build_file_id("archive.zip", "movies")).state
        )

    def test_build_scan_only_staging_root_file_promotes_to_downloaded_when_local_size_matches_remote_size(self):
        self.model_builder.set_remote_files([SystemFile("movie.mkv", 100, False)])
        self.model_builder.set_local_files([SystemFile("movie.mkv", 100, False, is_staging=True)])

        model = self.model_builder.build_model()

        staged_file = model.get_file("movie.mkv")
        self.assertEqual(ModelFile.State.DOWNLOADED, staged_file.state)
        self.assertEqual(100, staged_file.transferred_size)
        self.assertEqual(100, staged_file.download_progress)

    def test_build_scan_only_staging_root_archive_file_promotes_to_downloaded_when_local_size_matches_remote_size(self):
        self.model_builder.set_remote_files([SystemFile("archive.zip", 100, False)])
        self.model_builder.set_local_files([SystemFile("archive.zip", 100, False, is_staging=True)])
        self.model_builder.set_extracted_files({"archive.zip"})

        model = self.model_builder.build_model()

        self.assertEqual(ModelFile.State.DOWNLOADED, model.get_file("archive.zip").state)

    def test_build_scan_only_staging_root_archive_file_stays_default_when_local_size_is_short_even_with_persisted_markers(self):
        self.model_builder.set_remote_files([SystemFile("archive.zip", 100, False)])
        self.model_builder.set_local_files([SystemFile("archive.zip", 99, False, is_staging=True)])
        self.model_builder.set_downloaded_files({"archive.zip"})
        self.model_builder.set_extracted_files({"archive.zip"})

        model = self.model_builder.build_model()

        self.assertEqual(ModelFile.State.DEFAULT, model.get_file("archive.zip").state)

    def test_build_state_does_not_promote_staging_only_child_file_from_remote_size_match(self):
        remote_root = SystemFile("folder", 100, True)
        remote_child = SystemFile("archive.zip", 100, False)
        remote_root.add_child(remote_child)
        local_root = SystemFile("folder", 100, True)
        local_child = SystemFile("archive.zip", 100, False, is_staging=True)
        local_root.add_child(local_child)

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

        model = self.model_builder.build_model()

        built_root = model.get_file("folder")
        self.assertEqual(ModelFile.State.DEFAULT, built_root.state)
        self.assertEqual(ModelFile.State.DEFAULT, built_root.get_children()[0].state)

    def test_split_root_combines_final_and_staged_bytes_and_returns_exact_final_leaves(self):
        stamp = datetime(2026, 8, 11, 12, 0, 0)
        remote_root = SystemFile("release", 300, True)
        remote_root.add_child(SystemFile("E06.mkv", 100, False, time_modified=stamp, mtime_ns=1))
        remote_root.add_child(SystemFile("E07.mkv", 100, False))
        remote_nested = SystemFile("nested", 100, True)
        remote_nested.add_child(SystemFile("[E08]*.mkv", 100, False))
        remote_root.add_child(remote_nested)

        local_root = SystemFile("release", 180, True)
        local_root.add_child(SystemFile("E06.mkv", 100, False, time_modified=stamp, mtime_ns=1))
        local_root.add_child(SystemFile("E07.mkv", 80, False, is_staging=True))
        local_nested = SystemFile("nested", 0, True)
        local_nested.add_child(SystemFile("[E08]*.mkv", 0, False, is_staging=True))
        local_root.add_child(local_nested)

        running_status = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "release", "")
        running_status.total_transfer_state = LftpJobStatus.TransferState(80, 300, 27, 100, 3)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_lftp_statuses([running_status])

        model = self.model_builder.build_model()
        release = model.get_file("release")

        self.assertEqual(180, release.transferred_size)
        self.assertEqual(60, release.download_progress)
        self.assertEqual(("E06.mkv",), self.model_builder.get_trusted_final_leaf_paths("release"))

    def test_resumed_staging_status_reports_whole_root_progress_and_clamps(self):
        """LFTP counters cover its resumed subset, not the whole staged root."""
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("resume.bin", 1000, False)])
        self.model_builder.set_local_files([SystemFile("resume.bin", 700, False, is_staging=True)])

        def build_with_subset_progress(transferred: int):
            status = LftpJobStatus(
                0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "resume.bin", "",
            )
            status.total_transfer_state = LftpJobStatus.TransferState(
                transferred, 400, 25, 1000, 5,
            )
            self.model_builder.set_lftp_statuses([status])
            return self.model_builder.build_model().get_file("resume.bin")

        first = build_with_subset_progress(100)
        self.assertEqual(ModelFile.State.DOWNLOADING, first.state)
        self.assertEqual(700, first.transferred_size)
        self.assertEqual(70, first.download_progress)

        second = build_with_subset_progress(200)
        self.assertEqual(800, second.transferred_size)
        self.assertEqual(80, second.download_progress)

        clamped = build_with_subset_progress(900)
        self.assertEqual(1000, clamped.transferred_size)
        self.assertEqual(100, clamped.download_progress)
        self.assertLessEqual(clamped.transferred_size, clamped.remote_size)

    def test_running_mirror_subset_does_not_infer_undiscovered_root_bytes(self):
        stamp = 1_786_400_003_000_000_000
        remote_root = SystemFile("release", 1000, True)
        remote_root.add_child(SystemFile("final.mkv", 200, False, mtime_ns=stamp))
        remote_root.add_child(SystemFile("staged.mkv", 800, False, mtime_ns=stamp + 1_000_000_000))
        local_root = SystemFile("release", 231, True)
        local_root.add_child(SystemFile("final.mkv", 200, False, mtime_ns=stamp))
        staged = SystemFile("staged.mkv", 31, False, is_staging=True)
        staged.status_sidecar_ready = True
        local_root.add_child(staged)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

        def render(transferred: int, subset_total: int, job_id: int = 11):
            status = LftpJobStatus(
                job_id, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "release", "",
            )
            status.total_transfer_state = LftpJobStatus.TransferState(
                transferred, subset_total, 4, 100, 8,
            )
            self.model_builder.set_lftp_statuses([status])
            return self.model_builder.build_model().get_file("release")

        release = render(31, 700)

        # 31 raw MIRROR bytes plus the one verified final leaf; the 700-byte
        # discovered subset does not prove the remaining remote bytes done.
        self.assertEqual((231, 1000), (release.transferred_size, release.remote_size))
        self.assertEqual(23, release.download_progress)

        # A descending raw subset is still the same running job.  The
        # normalized root and its stored subset floor must both remain at the
        # already-published 231 bytes (final 200 + staged 31).
        lower_subset = render(20, 700)
        lowest_subset = render(10, 700)
        self.assertEqual((231, 1000), (lower_subset.transferred_size, lower_subset.remote_size))
        self.assertEqual((231, 1000), (lowest_subset.transferred_size, lowest_subset.remote_size))

        # A changing discovered subset cannot lower the same-job raw floor;
        # an explicit zero reset and a new job still start from raw bytes.
        continued = render(50, 900)
        self.assertEqual(250, continued.transferred_size)
        exact_root = render(60, 1000)
        self.assertEqual(260, exact_root.transferred_size)
        reset = render(0, 900)
        self.assertEqual(200, reset.transferred_size)
        replacement = render(10, 900, job_id=12)
        self.assertEqual(210, replacement.transferred_size)

    def test_verified_startup_queue_progress_requires_the_rendered_remote_and_local_sources(self):
        pair_id, name = "pair-a", "release"
        file_id = ModelFile.build_file_id(name, pair_id)
        stamp = 1_700_000_000_000_000_000

        def source(size, *, mtime_ns=stamp, collision=False):
            root = SystemFile(name, size, True, mtime_ns=mtime_ns)
            root.path_pair_id = pair_id
            child = SystemFile("content.bin", size, False, mtime_ns=mtime_ns)
            child.has_staging_collision = collision
            root.add_child(child)
            return root

        remote, local = source(100), source(11)
        request = SavedFolderRequest(
            SavedFolderSource(file_id, name, remote, "/remote", "/stage", "/final", (), "", False),
            pair_id, ("source", "roots"), (), 0, 0,
        )
        pending = SavedFolderQueueStatus(7, name, VerifiedSavedFolderProgress(request, local, 31))
        pending.path_pair_id = pair_id
        for boundary, current_remote, current_local in (
                ("matched", remote, local), ("changed_remote", source(100, mtime_ns=stamp + 1), local),
                ("collision", remote, source(11, collision=True)),
        ):
            with self.subTest(boundary=boundary):
                builder = ModelBuilder()
                builder.set_remote_files([current_remote])
                builder.set_local_files([current_local])
                builder.set_lftp_statuses([pending])
                root = builder.build_model().get_file(file_id)
                self.assertIs(root.state, ModelFile.State.QUEUED)
                self.assertEqual(root.remote_size, 100)
                if boundary == "matched":
                    self.assertEqual((root.transferred_size, root.download_progress), (31, 31))
                else:
                    self.assertNotEqual(root.transferred_size, 31)

    def test_startup_mirror_progress_adds_only_verified_stage_and_current_session_bytes(self):
        stamp = 1_700_000_000_000_000_000
        file_id = ModelFile.build_file_id("release", "pair-a")
        for boundary in ("zero", "new_job", "changed_source", "stop", "ambiguous"):
            with self.subTest(boundary=boundary):
                builder = ModelBuilder()
                remote = SystemFile("release", 100, True, mtime_ns=stamp)
                remote.path_pair_id = "pair-a"
                remote.add_child(SystemFile("retained.bin", 20, False, mtime_ns=stamp))
                remote.add_child(SystemFile("active.bin", 80, False, mtime_ns=stamp))
                final = SystemFile("release", 20, True)
                final.path_pair_id = "pair-a"
                final.add_child(SystemFile("retained.bin", 20, False, mtime_ns=stamp))
                builder.set_remote_files([remote])
                builder.set_local_files([final])
                builder.build_model()
                builder.set_startup_folder_progress(file_id, remote, "source-digest", 31, queued_final_bytes=20)

                def status(job, raw):
                    row, = LftpJobStatusParser().parse(
                        "[0] queue (sftp://user:@localhost)\n"
                        "sftp://user:@localhost/remote\n"
                        "Queue is running.\n"
                        f"[{job}] mirror -c --exclude ^retained\\.bin$ /remote/release /local/ -- {raw}/80 (0%)\n"
                    )
                    row.path_pair_id = "pair-a"
                    return row

                first = status(7, 10)
                first.total_transfer_state = LftpJobStatus.TransferState(None, None, None, None, None)
                builder.confirm_startup_folder_progress(file_id, first)
                builder.set_lftp_statuses([first])
                first_overlay = builder.build_read_only_lftp_root_counter_overlays({file_id})
                self.assertEqual(51, first_overlay[file_id].transferred_size)
                builder.revoke_changed_startup_folder_final_progress({("other-pair", "release")})
                self.assertTrue(builder.has_startup_folder_final_progress())

                native = status(7, 10)
                builder.confirm_startup_folder_progress(file_id, native)
                builder.set_lftp_statuses([native])
                self.assertFalse(builder.has_startup_folder_final_progress())
                overlay = builder.build_read_only_lftp_root_counter_overlays({file_id})
                self.assertEqual(61, overlay[file_id].transferred_size)
                row = builder.build_model().published_file(file_id)
                self.assertEqual((61, 61), (row.transferred_size, row.download_progress))
                self.assertFalse(row.complete_local_coverage)
                self.assertEqual(10, native.total_transfer_state.size_local)
                snapshots = builder._ModelBuilder__recent_live_transfer_snapshots
                self.assertEqual(10, snapshots[file_id].subset_size_local)

                peer = SystemFile("release", 42, False, mtime_ns=stamp)
                peer.path_pair_id = "pair-b"
                builder.set_remote_files([peer, remote])
                self.assertEqual(61, builder.build_model().published_file(file_id).transferred_size)
                self.assertNotIn(ModelFile.build_file_id(peer.name, peer.path_pair_id),
                                 builder._ModelBuilder__startup_folder_progress)

                successor = SystemFile("release", 100, True, mtime_ns=stamp)
                successor.path_pair_id = "pair-a"
                successor.add_child(SystemFile("retained.bin", 20, False, mtime_ns=stamp))
                successor.add_child(SystemFile("active.bin", 80, False, mtime_ns=stamp))
                builder.rebind_startup_folder_progress_sources(
                    lambda pair, name: (successor, "source-digest") if (pair, name) == ("pair-a", "release") else None,
                )
                builder.set_remote_files([successor])
                self.assertEqual(61, builder.build_model().published_file(file_id).transferred_size)

                next_status = status(7, 11)
                if boundary == "zero":
                    next_status = status(7, 0)
                if boundary == "new_job":
                    next_status = status(8, 11)
                if boundary == "changed_source":
                    changed = SystemFile("release", 100, True, mtime_ns=stamp)
                    changed.path_pair_id = "pair-a"
                    changed.add_child(SystemFile("retained.bin", 20, False, mtime_ns=stamp))
                    changed.add_child(SystemFile("active.bin", 80, False, mtime_ns=stamp + 1))
                    builder.set_remote_files([changed])
                if boundary == "stop":
                    builder.evict_transfer_progress_for_lifecycle({file_id})
                    builder.set_stopped_files({file_id})
                builder.set_lftp_statuses([next_status, next_status] if boundary == "ambiguous" else [next_status])
                self.assertNotIn(file_id, builder._ModelBuilder__startup_folder_progress)
                after = builder.build_model().published_file(file_id)
                self.assertFalse(after.complete_local_coverage)
                if boundary in ("zero", "new_job", "changed_source"):
                    self.assertLessEqual(after.transferred_size, 31)

    def test_running_mirror_subset_preserves_retained_stop_progress(self):
        stamp = 1_786_400_003_000_000_000
        remote_root = SystemFile("release", 1000, True)
        remote_root.add_child(SystemFile("final.mkv", 200, False, mtime_ns=stamp))
        remote_root.add_child(SystemFile("staged.mkv", 800, False, mtime_ns=stamp + 1_000_000_000))
        local_root = SystemFile("release", 231, True)
        local_root.add_child(SystemFile("final.mkv", 200, False, mtime_ns=stamp))
        staged = SystemFile("staged.mkv", 31, False, is_staging=True)
        staged.status_sidecar_ready = True
        local_root.add_child(staged)
        status = LftpJobStatus(
            12, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "release", "",
        )
        status.total_transfer_state = LftpJobStatus.TransferState(31, 700, 4, 100, 8)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_lftp_statuses([status])
        self.model_builder.set_stopped_files({"release"})

        stopped = self.model_builder.build_model().get_file("release")
        self.assertEqual((231, 1000), (stopped.transferred_size, stopped.remote_size))
        self.model_builder.set_lftp_statuses([])

        retained = self.model_builder.build_model().get_file("release")

        self.assertTrue(retained.explicitly_stopped)
        self.assertEqual((231, 1000), (retained.transferred_size, retained.remote_size))

        self.model_builder.set_stopped_files(set())
        status.total_transfer_state = LftpJobStatus.TransferState(0, 700, 0, 100, 8)
        self.model_builder.set_lftp_statuses([status])
        reset = self.model_builder.build_model().get_file("release")
        self.assertEqual((200, 1000), (reset.transferred_size, reset.remote_size))

        # Recreate the stopped floor, then resume with a replacement job. Its
        # raw bytes are authoritative and must not inherit the old lifecycle.
        status.total_transfer_state = LftpJobStatus.TransferState(31, 700, 4, 100, 8)
        self.model_builder.set_stopped_files({"release"})
        self.model_builder.build_model()
        self.model_builder.set_lftp_statuses([])
        self.model_builder.build_model()
        self.model_builder.set_stopped_files(set())
        replacement = LftpJobStatus(
            13, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "release", "",
        )
        replacement.total_transfer_state = LftpJobStatus.TransferState(10, 700, 1, 100, 8)
        self.model_builder.set_lftp_statuses([replacement])

        resumed_replacement = self.model_builder.build_model().get_file("release")

        self.assertEqual((210, 1000), (resumed_replacement.transferred_size, resumed_replacement.remote_size))

    def test_resumed_subset_progress_resets_and_stays_monotonic_within_one_lftp_lifecycle(self):
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("resume.bin", 1000, False)])
        self.model_builder.set_local_files([SystemFile("resume.bin", 700, False, is_staging=True)])

        def render(transferred: int, subset_total: int, percent: int, job_id: int = 7):
            status = LftpJobStatus(
                job_id, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "resume.bin", "",
            )
            status.total_transfer_state = LftpJobStatus.TransferState(
                transferred, subset_total, percent, 1000, 5,
            )
            self.model_builder.set_lftp_statuses([status])
            return self.model_builder.build_model().get_file("resume.bin")

        initial = render(200, 400, 50)
        self.assertEqual(800, initial.transferred_size)

        # The same job can return from a resumed subset total to an exact
        # whole-root total. Its raw 700-byte report must not discard the
        # established 800-byte whole-root floor.
        exact_root_total = render(700, 1000, 70)
        self.assertEqual(800, exact_root_total.transferred_size)
        self.assertEqual(80, exact_root_total.download_progress)

        # A zero report is a lifecycle reset, not the implicit 600-byte base
        # inferred from an old partial staging scan.
        reset = render(0, 400, 0)
        self.assertEqual(0, reset.transferred_size)
        self.assertEqual(0, reset.download_progress)

        resumed = render(50, 600, 8)
        self.assertEqual(450, resumed.transferred_size)
        self.assertEqual(45, resumed.download_progress)

        # Later subset-total changes in the same LFTP job cannot regress the
        # current whole-root checkpoint.
        monotonic = render(100, 600, 17)
        self.assertGreaterEqual(monotonic.transferred_size, resumed.transferred_size)
        self.assertLessEqual(monotonic.transferred_size, monotonic.remote_size)

        # A replacement LFTP job is a new lifecycle, so its subset baseline
        # is not held to the prior job's display floor.
        new_lifecycle = render(100, 600, 17, job_id=8)
        self.assertEqual(500, new_lifecycle.transferred_size)

        oversized_subset = render(100, 1200, 8, job_id=8)
        self.assertGreaterEqual(oversized_subset.transferred_size, new_lifecycle.transferred_size)
        self.assertLessEqual(oversized_subset.transferred_size, oversized_subset.remote_size)

    def test_resumed_subset_zero_reset_preserves_only_verified_split_root_final_bytes(self):
        stamp = 1_700_000_000_000_000_000
        remote_root = SystemFile("release", 300, True)
        remote_root.add_child(SystemFile("complete.mkv", 100, False, mtime_ns=stamp))
        remote_root.add_child(SystemFile("staged.mkv", 200, False, mtime_ns=stamp + 1_000_000_000))
        local_root = SystemFile("release", 150, True)
        local_root.add_child(SystemFile("complete.mkv", 100, False, mtime_ns=stamp))
        local_root.add_child(SystemFile("staged.mkv", 50, False, is_staging=True))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

        def render(transferred: int, percent: int):
            status = LftpJobStatus(
                8, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "release", "",
            )
            status.total_transfer_state = LftpJobStatus.TransferState(
                transferred, 200, percent, 1000, 5,
            )
            self.model_builder.set_lftp_statuses([status])
            return self.model_builder.build_model().get_file("release")

        self.assertEqual(150, render(50, 25).transferred_size)
        reset = render(0, 0)
        self.assertEqual(100, reset.transferred_size)
        self.assertEqual(33, reset.download_progress)

    def test_queue_exclusion_precision_identity_completes_root_after_delta_only_transfer(self):
        remote_root = SystemFile("release", 200, True)
        remote_root.add_child(SystemFile(
            "E06.mkv", 100, False,
            time_modified=datetime(2026, 8, 11, 12, 0, 0), mtime_ns=1786400003444444444
        ))
        remote_root.add_child(SystemFile("E07.mkv", 100, False, mtime_ns=1786400004000000000))
        local_root = SystemFile("release", 120, True)
        # Display timestamps can differ by timezone, but the raw scanner
        # nanoseconds remain the identity proof for a final leaf.
        local_root.add_child(SystemFile(
            "E06.mkv", 100, False,
            time_modified=datetime(2026, 8, 11, 14, 0, 0), mtime_ns=1786400003000000000
        ))
        local_root.add_child(SystemFile(
            "E07.mkv", 20, False, is_staging=True, mtime_ns=1786400004000000000,
        ))
        running_status = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "release", "")
        running_status.total_transfer_state = LftpJobStatus.TransferState(20, 200, 10, 100, 3)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_lftp_statuses([running_status])

        release = self.model_builder.build_model().get_file("release")

        # Queue omits E06 and root progress includes it using the same
        # portable LFTP identity, leaving only E07 for the delta transfer.
        self.assertEqual(120, release.transferred_size)
        self.assertEqual(60, release.download_progress)
        self.assertEqual(("E06.mkv",), self.model_builder.get_trusted_final_leaf_paths("release"))
        self.assertFalse(self.model_builder.has_verified_complete_staging_remote_identity("release"))

        completed_root = SystemFile("release", 200, True)
        completed_root.add_child(SystemFile(
            "E06.mkv", 100, False,
            time_modified=datetime(2026, 8, 11, 14, 0, 0), mtime_ns=1786400003000000000,
        ))
        completed_root.add_child(SystemFile(
            "E07.mkv", 100, False, is_staging=True, mtime_ns=1786400004000000000,
        ))
        self.model_builder.set_local_files([completed_root])
        self.model_builder.set_lftp_statuses([])

        completed = self.model_builder.build_model().get_file("release")
        self.assertTrue(self.model_builder.has_verified_complete_staging_remote_identity("release"))
        self.assertEqual(ModelFile.State.DOWNLOADED, completed.state)

    def test_folder_restart_retirement_requires_verified_final_leaves(self):
        remote = SystemFile("folder", 0, True)
        remote.add_child(SystemFile("media.bin", 100, False, mtime_ns=1_700_000_100_125_000_000))
        self.model_builder.set_remote_files([remote])
        for staged, mtime_ns, expected in (
                (True, 1_700_000_100_000_000_000, False),
                (False, 1_700_000_101_000_000_000, False),
                (False, 1_700_000_100_000_000_000, True),
        ):
            with self.subTest(staged=staged, mtime_ns=mtime_ns):
                local = SystemFile("folder", 0, True, has_staging_origin=staged)
                local.add_child(SystemFile("media.bin", 100, False, is_staging=staged, mtime_ns=mtime_ns))
                self.model_builder.set_local_files([local])
                self.assertIs(expected, self.model_builder.has_verified_final_folder_identity("folder"))

    def test_queue_exclusion_trace_covers_fractional_overlap_delta_and_staging_sibling(self):
        base_mtime_ns = 1_700_000_000_000_000_000
        remote_root = SystemFile("sample-directory", 30, True)
        remote_root.add_child(SystemFile("fractional.bin", 10, False, mtime_ns=base_mtime_ns + 400_000_000))
        remote_root.add_child(SystemFile("whole-second.bin", 10, False, mtime_ns=base_mtime_ns + 400_000_000))
        remote_root.add_child(SystemFile("remote-only.bin", 10, False, mtime_ns=base_mtime_ns + 400_000_000))
        local_root = SystemFile("sample-directory", 30, True)
        local_root.add_child(SystemFile("fractional.bin", 10, False, mtime_ns=base_mtime_ns + 900_000_000))
        local_root.add_child(SystemFile("whole-second.bin", 10, False, mtime_ns=base_mtime_ns))
        local_root.add_child(SystemFile("staging-sibling.bin", 10, False, is_staging=True, mtime_ns=base_mtime_ns))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        collector = self.__enable_trace()

        self.assertEqual(("whole-second.bin",), self.model_builder.get_trusted_final_leaf_paths("sample-directory"))
        self.assertEqual(("whole-second.bin",), self.model_builder.get_trusted_final_leaf_paths("sample-directory"))

        time.sleep(0.05)
        entries = collector.snapshot()["entries"]
        self.assertEqual(1, len(entries))
        entry = entries[0]
        self.assertEqual("queue_exclusion_decision", entry["message"])
        self.assertEqual("fractional_mtime_redownload.queue_exclusion.v2", entry["details"]["schema"])
        self.assertTrue(entry["corr_id"].startswith("fractional-mtime:"))
        self.assertIsNone(entry["file_id"])
        self.assertIsNone(entry["path_pair_id"])
        self.assertEqual(1, len(collector.snapshot(corr_id=entry["corr_id"])["entries"]))
        details = entry["details"]
        self.assertTrue(details["leaf_observations_present"]["remote_leaf_present"])
        self.assertTrue(details["leaf_observations_present"]["remote_only_leaf_present"])
        self.assertTrue(details["leaf_observations_present"]["local_only_leaf_present"])
        self.assertTrue(details["leaf_observations_present"]["staging_sibling_leaf_present"])
        self.assertTrue(details["decisions"]["excluded"])
        self.assertTrue(details["decisions"]["rejected"])
        self.assertTrue(details["mtime_categories_present"]["raw_mismatch_present"])
        self.assertTrue(details["mtime_categories_present"]["portable_second_match_present"])
        self.assertTrue(details["mtime_categories_present"]["missing_present"])
        self.assertTrue(details["readiness_reasons"]["local_present"])
        self.assertTrue(details["readiness_reasons"]["remote_present"])
        self.assertNotIn("leaf_counts", details)
        self.assertNotIn("readiness_reason_counts", details)
        self.assertNotIn("rejection_reason_counts", details)
        self.assertNotIn("exclusion_paths_count", details)
        self.assertNotIn("leaf_observations", details)
        self.assertNotIn("mtime_comparison", details)
        self.__assert_no_exact_count_fields(details)
        self.assertNotIn("sample-directory", str(entry))
        self.assertNotIn("fractional.bin", str(entry))
        self.assertNotIn(str(base_mtime_ns), str(entry))

    def test_model_presentation_trace_is_gated_before_trace_only_work(self):
        remote_root = SystemFile("sample-directory", 10, True)
        remote_root.add_child(SystemFile("remote.bin", 10, False))
        local_root = SystemFile("sample-directory", 10, True)
        local_root.add_child(SystemFile("local.bin", 10, False))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        collector = self.__enable_trace(False)

        with patch.object(
                self.model_builder,
                "_ModelBuilder__record_model_presentation_anomaly",
                side_effect=AssertionError("disabled presentation trace did trace-only work"),
        ), patch(
                "controller.model_builder.opaque_trace_correlation",
                side_effect=AssertionError("disabled presentation trace correlated"),
        ):
            self.model_builder.build_model()

        time.sleep(0.05)
        self.assertEqual([], collector.snapshot()["entries"])

    def test_model_presentation_trace_reports_raw_visible_and_child_presence_split(self):
        remote_root = SystemFile("sample-directory", 10, True)
        remote_root.add_child(SystemFile("remote.bin", 10, False))
        local_root = SystemFile("sample-directory", 10, True)
        local_root.add_child(SystemFile("local.bin", 10, False))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        collector = self.__enable_trace()

        self.model_builder.build_model()

        entries = [
            entry for entry in self.__trace_entries(collector)
            if entry["message"] == "model_presentation_anomaly"
        ]
        self.assertEqual(1, len(entries))
        entry = entries[0]
        self.assertEqual("model_builder.model_presentation.v1", entry["details"]["schema"])
        self.assertEqual(1, entry["details"]["version"])
        self.assertEqual("default", entry["details"]["raw_state"])
        self.assertEqual("stopped", entry["details"]["derived_visible_state"])
        self.assertEqual({
            "remote_present": True,
            "local_present": True,
            "root_child_split": True,
        }, entry["details"]["presence"])
        self.assertTrue(entry["details"]["transferable"])
        self.assertFalse(entry["details"]["coverage"])
        self.assertFalse(entry["details"]["stopped"])
        self.assertEqual({
            "total": 2,
            "remote_only": 1,
            "local_only": 1,
            "both": 0,
            "downloaded_presentation": 0,
            "local_only_presentation": 1,
        }, entry["details"]["child_counts"])
        self.assertIsNone(entry["file_id"])
        self.assertIsNone(entry["path_pair_id"])
        self.assertIsNone(entry["path_pair_name"])
        self.assertTrue(entry["corr_id"])
        self.assertNotIn("sample-directory", str(entry))
        self.assertNotIn("remote.bin", str(entry))
        self.assertNotIn("local.bin", str(entry))

    def test_model_presentation_trace_is_quiet_for_normal_model(self):
        remote_file = SystemFile("sample.bin", 10, False)
        local_file = SystemFile("sample.bin", 10, False)
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        collector = self.__enable_trace()

        self.model_builder.build_model()

        self.assertFalse(any(
            entry["message"] == "model_presentation_anomaly"
            for entry in self.__trace_entries(collector)
        ))

    def test_disabled_model_presentation_gate_does_not_reset_existing_trace_deduplication(self):
        remote_root = SystemFile("sample-directory", 10, True)
        remote_root.add_child(SystemFile("remote.bin", 10, False))
        local_root = SystemFile("sample-directory", 10, True)
        local_root.add_child(SystemFile("local.bin", 10, False))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.__trace_enabled = [True]
        collector = BreadcrumbTraceCollector(
            lambda: self.__trace_enabled[0],
            policy={"default": "info", "rules": {"model.presentation": "off"}},
        )
        self.model_builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())

        self.model_builder.build_model()
        self.model_builder.request_rebuild()
        self.model_builder.build_model()

        root_events = [
            entry for entry in self.__trace_entries(collector, include_root_decisions=True)
            if entry["message"] == "root_default_decision"
        ]
        self.assertEqual(1, len(root_events))
        self.assertEqual(2, root_events[0]["repeat_count"])
        self.assertFalse(any(
            entry["message"] == "model_presentation_anomaly"
            for entry in self.__trace_entries(collector, include_root_decisions=True)
        ))

    def test_queue_exclusion_trace_marks_local_readiness_unknown_and_is_disabled_cleanly(self):
        base_mtime_ns = 1_700_000_000_000_000_000
        remote_root = SystemFile("sample-directory", 10, True)
        remote_root.add_child(SystemFile("remote.bin", 10, False, mtime_ns=base_mtime_ns))
        local_root = SystemFile("sample-directory", 10, True)
        local_root.add_child(SystemFile("remote.bin", 10, False, mtime_ns=base_mtime_ns))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        collector = self.__enable_trace()
        self.model_builder.set_unknown_local_path_pair_ids({None})
        emitter = self.model_builder._ModelBuilder__stop_resume_trace_breadcrumb
        record = MagicMock(wraps=emitter.record)
        emitter.record = record

        self.assertEqual((), self.model_builder.get_trusted_final_leaf_paths("sample-directory"))
        time.sleep(0.05)
        all_entries = collector.snapshot()["entries"]
        entries = [
            entry for entry in all_entries
            if entry["message"] == "queue_exclusion_decision"
        ]
        self.assertEqual(1, len(entries))
        entry = entries[0]
        self.assertTrue(entry["corr_id"].startswith("fractional-mtime:"))
        self.assertEqual("unknown", entry["details"]["readiness_reason"])
        self.assertTrue(entry["details"]["readiness"]["local_readiness_unknown"])
        raw_details = next(
            call.args[2] for call in record.call_args_list
            if call.args[1] == "queue_exclusion_decision"
        )
        self.assertTrue(raw_details["rejection_reasons"]["not_ready_present"])
        # Collector normalization currently omits this bounded presence field.
        # Preserve the observed coverage gap for follow-up; never use it as
        # Queue evidence when judging readiness.
        self.assertNotIn("not_ready_present", entry["details"]["rejection_reasons"])
        self.assertNotIn("rejection_reason_counts", entry["details"])
        self.assertNotIn("sample-directory", str(all_entries))
        self.assertNotIn("remote.bin", str(all_entries))

        disabled_collector = self.__enable_trace(False)
        self.model_builder.set_unknown_local_path_pair_ids(set())
        with patch(
                "controller.model_builder.QueueExclusionObservations",
                side_effect=AssertionError("disabled Queue trace allocated observations"),
        ), patch.object(
                self.model_builder,
                "_ModelBuilder__record_queue_exclusion_trace",
                side_effect=AssertionError("disabled Queue trace emitted a breadcrumb"),
        ):
            self.assertEqual(
                ("remote.bin",),
                self.model_builder.get_trusted_final_leaf_paths("sample-directory"),
            )
        time.sleep(0.05)
        self.assertEqual([], disabled_collector.snapshot()["entries"])

    def test_queue_exclusion_trace_retries_after_enqueue_only_admission(self):
        remote_root = SystemFile("sample-directory", 10, True)
        remote_root.add_child(SystemFile("remote.bin", 10, False, mtime_ns=1_700_000_000_000_000_000))
        local_root = SystemFile("sample-directory", 10, True)
        local_root.add_child(SystemFile("remote.bin", 10, False, mtime_ns=1_700_000_000_000_000_000))
        emitter = MagicMock(spec=["is_enabled", "record"])
        emitter.is_enabled.return_value = True
        # A worker emitter can only report enqueue admission, not retention.
        emitter.record.return_value = "enqueued"
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_stop_resume_trace_breadcrumb(emitter)

        self.assertEqual(("remote.bin",), self.model_builder.get_trusted_final_leaf_paths("sample-directory"))
        self.assertEqual(("remote.bin",), self.model_builder.get_trusted_final_leaf_paths("sample-directory"))

        self.assertEqual(2, emitter.record.call_count)

    def test_lifecycle_trace_retries_after_loss_instead_of_caching_enqueue(self):
        emitter = MagicMock(spec=["is_enabled", "record"])
        emitter.is_enabled.return_value = True
        emitter.record.side_effect = ("dropped", "enqueued")
        self.model_builder.set_stop_resume_trace_breadcrumb(emitter)
        recorder = self.model_builder._ModelBuilder__record_lifecycle_persist_breadcrumb_for_file_id

        recorder("persist_authority_before", "opaque-subject", {"state": "default"})
        recorder("persist_authority_before", "opaque-subject", {"state": "default"})

        self.assertEqual(2, emitter.record.call_count)

    def test_lifecycle_coalescing_keeps_event_and_subject_identity_isolated(self):
        collector = self.__enable_trace()
        recorder = self.model_builder._ModelBuilder__record_lifecycle_persist_breadcrumb_for_file_id
        details = {"state": "default"}

        recorder("persist_authority_before", "subject-a", details)
        recorder("persist_authority_before", "subject-a", details)
        recorder("persist_authority_before", "subject-b", details)
        recorder("persist_authority_after", "subject-a", details)

        entries = self.__trace_entries(collector)
        self.assertEqual(3, len(entries))
        self.assertEqual(2, next(
            entry["repeat_count"] for entry in entries
            if entry["message"] == "persist_authority_before" and entry["repeat_count"] == 2
        ))
        self.assertEqual(
            2,
            len({entry["corr_id"] for entry in entries if entry["message"] == "persist_authority_before"}),
        )

    def test_split_root_rejects_unequal_epoch_mtime_even_with_equal_naive_display_time(self):
        displayed_time = datetime(2026, 8, 11, 12, 0, 0)
        remote_root = SystemFile("release", 200, True)
        remote_root.add_child(SystemFile(
            "E06.mkv", 100, False, time_modified=displayed_time, mtime_ns=1786400004000000000
        ))
        remote_root.add_child(SystemFile("E07.mkv", 100, False))
        local_root = SystemFile("release", 120, True)
        local_root.add_child(SystemFile(
            "E06.mkv", 100, False, time_modified=displayed_time, mtime_ns=1786400003000000000
        ))
        local_root.add_child(SystemFile("E07.mkv", 20, False, is_staging=True))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

        self.assertEqual((), self.model_builder.get_trusted_final_leaf_paths("release"))

    def test_split_root_does_not_trust_legacy_leaf_without_epoch_mtime(self):
        displayed_time = datetime(2026, 8, 11, 12, 0, 0)
        remote_root = SystemFile("release", 200, True)
        remote_root.add_child(SystemFile("E06.mkv", 100, False, time_modified=displayed_time))
        remote_root.add_child(SystemFile("E07.mkv", 100, False))
        local_root = SystemFile("release", 120, True)
        local_root.add_child(SystemFile("E06.mkv", 100, False, time_modified=displayed_time))
        local_root.add_child(SystemFile("E07.mkv", 20, False, is_staging=True))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

        self.assertEqual((), self.model_builder.get_trusted_final_leaf_paths("release"))

    def test_active_staging_does_not_supersede_final_for_equal_lftp_epoch_across_display_timezones(self):
        final_file = SystemFile(
            "movie.mkv", 100, False,
            time_modified=datetime(2026, 8, 11, 12, 0, 0), mtime_ns=1786400003000000000
        )
        remote_file = SystemFile(
            "movie.mkv", 100, False,
            time_modified=datetime(2026, 8, 11, 14, 0, 0), mtime_ns=1786400003444444444
        )
        active_staging = SystemFile("movie.mkv", 20, False, is_staging=True)
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([final_file])
        self.model_builder.set_active_files([active_staging])

        effective_file = self.model_builder._ModelBuilder__build_effective_local_files()["movie.mkv"]

        self.assertIs(final_file, effective_file)

    def test_active_staging_supersedes_final_for_next_lftp_epoch_second(self):
        final_file = SystemFile(
            "movie.mkv", 100, False, time_modified=datetime(2026, 8, 11, 14, 0, 0), mtime_ns=1786400003000000000
        )
        remote_file = SystemFile(
            "movie.mkv", 100, False, time_modified=datetime(2026, 8, 11, 12, 0, 0), mtime_ns=1786400004000000000
        )
        active_staging = SystemFile("movie.mkv", 20, False, is_staging=True)
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([final_file])
        self.model_builder.set_active_files([active_staging])

        effective_file = self.model_builder._ModelBuilder__build_effective_local_files()["movie.mkv"]

        self.assertIs(active_staging, effective_file)

    def test_active_staging_does_not_supersede_final_for_older_epoch_despite_newer_display_time(self):
        final_file = SystemFile(
            "movie.mkv", 100, False, time_modified=datetime(2026, 8, 11, 12, 0, 0), mtime_ns=1786400004000000000
        )
        remote_file = SystemFile(
            "movie.mkv", 100, False, time_modified=datetime(2026, 8, 11, 14, 0, 0), mtime_ns=1786400003000000000
        )
        active_staging = SystemFile("movie.mkv", 20, False, is_staging=True)
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([final_file])
        self.model_builder.set_active_files([active_staging])

        effective_file = self.model_builder._ModelBuilder__build_effective_local_files()["movie.mkv"]

        self.assertIs(final_file, effective_file)

    def test_remote_resume_source_identity_uses_portable_raw_second(self):
        remote = SystemFile("movie.mkv", 100, False, mtime_ns=1700000000123456789)
        self.model_builder.set_remote_files([remote])

        self.assertEqual((100, 1700000000), self.model_builder.get_remote_resume_source_identity("movie.mkv", None))

        self.model_builder.set_remote_files([SystemFile("movie.mkv", 100, False)])
        self.assertIsNone(self.model_builder.get_remote_resume_source_identity("movie.mkv", None))

    def test_nested_remote_resume_identity_uses_exact_scanned_pair_and_path(self):
        with tempfile.TemporaryDirectory() as work:
            roots = []
            for pair, size in (("pair-a", 3), ("pair-b", 7)):
                base = Path(work, pair)
                for parent, count in (("first", size), ("second", size + 1)):
                    folder = base / "root" / parent
                    folder.mkdir(parents=True)
                    leaf = folder / "same.bin"
                    leaf.write_bytes(b"x" * count)
                    os.utime(leaf, ns=(1700000000123456789, 1700000000123456789))
                scanned = SystemScanner(str(base)).scan()
                self.assertEqual(1, len(scanned))
                scanned[0].path_pair_id = pair
                roots.extend(scanned)
            self.model_builder.set_remote_files(roots)
            identity = self.model_builder.get_remote_resume_source_identity
            self.assertEqual((3, 1700000000), identity("root/first/same.bin", "pair-a"))
            self.assertEqual((4, 1700000000), identity("root/second/same.bin", "pair-a"))
            self.assertEqual((7, 1700000000), identity("root/first/same.bin", "pair-b"))
            self.assertIsNone(identity("root/first/missing.bin", "pair-a"))
            self.assertIsNone(identity("root/first/same.bin", "pair-c"))
            self.assertIsNone(identity("root/first/../second/same.bin", "pair-a"))
            self.assertIsNone(identity("root/first", "pair-a"))

    @unittest.skipIf(os.name == "nt", "Filename requires Linux path semantics")
    def test_resume_identity_json_shaped_unpaired_path_cannot_alias_pair(self):
        with tempfile.TemporaryDirectory() as work:
            unpaired = Path(work, "unpaired")
            paired = Path(work, "paired")
            unpaired_leaf = unpaired / '["pair-a","root' / 'leaf.bin"]'
            paired_leaf = paired / "root" / "leaf.bin"
            for leaf, size in ((unpaired_leaf, 3), (paired_leaf, 7)):
                leaf.parent.mkdir(parents=True)
                leaf.write_bytes(b"x" * size)
                os.utime(leaf, ns=(1700000000123456789, 1700000000123456789))
            unpaired_roots = SystemScanner(str(unpaired)).scan()
            paired_roots = SystemScanner(str(paired)).scan()
            paired_roots[0].path_pair_id = "pair-a"
            self.model_builder.set_remote_files(unpaired_roots + paired_roots)
            unpaired_path = '["pair-a","root/leaf.bin"]'
            self.assertEqual(unpaired_path, ModelFile.build_file_id("root/leaf.bin", "pair-a"))
            self.assertEqual((3, 1700000000),
                             self.model_builder.get_remote_resume_source_identity(unpaired_path, None))
            self.assertEqual((7, 1700000000),
                             self.model_builder.get_remote_resume_source_identity("root/leaf.bin", "pair-a"))
            self.assertIsNone(self.model_builder.get_remote_resume_source_identity("root/leaf.bin", "pair-b"))

    def test_active_staging_does_not_supersede_final_without_epoch_provenance(self):
        final_file = SystemFile(
            "movie.mkv", 100, False, time_modified=datetime(2026, 8, 11, 12, 0, 0)
        )
        remote_file = SystemFile(
            "movie.mkv", 100, False, time_modified=datetime(2026, 8, 11, 14, 0, 0)
        )
        active_staging = SystemFile("movie.mkv", 20, False, is_staging=True)
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([final_file])
        self.model_builder.set_active_files([active_staging])

        effective_file = self.model_builder._ModelBuilder__build_effective_local_files()["movie.mkv"]

        self.assertIs(final_file, effective_file)

    def test_active_staging_overlay_preserves_verified_split_root_final_leaves_and_completion(self):
        mtime_ns = 1786400003000000000
        remote_root = SystemFile("release", 28, True)
        remote_root.add_child(SystemFile("E06.mkv", 10, False, mtime_ns=mtime_ns))
        remote_root.add_child(SystemFile("E07.mkv", 7, False))
        remote_nested = SystemFile("nested", 11, True)
        remote_nested.add_child(SystemFile("E06.mkv", 11, False))
        remote_root.add_child(remote_nested)

        final_e06 = SystemFile("E06.mkv", 10, False, mtime_ns=mtime_ns)
        staged_e07 = SystemFile("E07.mkv", 7, False, is_staging=True)
        staged_nested = SystemFile("nested", 11, True, is_staging=True)
        staged_nested.add_child(SystemFile("E06.mkv", 11, False, is_staging=True))
        stale_staged = SystemFile("stale.mkv", 5, False, is_staging=True)
        merged_local_root = SystemFile("release", 33, True)
        merged_local_root.add_child(final_e06)
        merged_local_root.add_child(staged_e07)
        merged_local_root.add_child(staged_nested)
        merged_local_root.add_child(stale_staged)

        active_e07 = SystemFile("E07.mkv", 7, False)
        active_e07.status_sidecar_ready = True
        active_nested = SystemFile("nested", 11, True)
        active_nested.add_child(SystemFile("E06.mkv", 11, False))
        # ActiveScanner historically returns this staging-root tree without
        # location flags; ModelBuilder owns the semantic normalization.
        active_root = SystemFile("release", 18, True)
        active_root.add_child(active_e07)
        active_root.add_child(active_nested)

        running_status = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "release", "")
        running_status.total_transfer_state = LftpJobStatus.TransferState(18, 28, 64, 100, 1)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([merged_local_root])
        self.model_builder.set_active_files([active_root])
        self.model_builder.set_lftp_statuses([running_status])

        effective_root = self.model_builder._ModelBuilder__build_effective_local_files()["release"]
        effective_children = {child.name: child for child in effective_root.iter_children()}

        self.assertTrue(active_root.is_staging)
        self.assertTrue(active_nested.is_staging)
        self.assertEqual(28, effective_root.size)
        self.assertIs(final_e06, effective_children["E06.mkv"])
        self.assertNotIn("stale.mkv", effective_children)
        self.assertTrue(effective_children["E07.mkv"].status_sidecar_ready)

        release = self.model_builder.build_model().get_file("release")
        release_children = {child.name: child for child in release.get_children()}

        self.assertEqual(ModelFile.State.DOWNLOADED, release.state)
        self.assertEqual(28, release.local_size)
        self.assertEqual(28, release.transferred_size)
        self.assertTrue(release.complete_local_coverage)
        self.assertTrue(release_children["E06.mkv"].local_present)
        self.assertTrue(release_children["E06.mkv"].complete_local_coverage)
        self.assertTrue(release_children["nested"].complete_local_coverage)
        self.assertEqual(ModelFile.State.DEFAULT, release_children["nested"].state)
        self.assertEqual("downloaded", Controller._model_record_visible_state(release_children["nested"]))
        self.assertEqual(10, release_children["E06.mkv"].transferred_size)
        self.assertTrue(self.model_builder.has_complete_local_coverage("release"))

        # The active tree remains complete after the LFTP status vanishes;
        # ModelUpdater's pending-completion move gate uses this exact query.
        self.model_builder.set_lftp_statuses([])
        self.model_builder.build_model()
        self.assertTrue(self.model_builder.has_complete_local_coverage("release"))

    def test_saved_folder_resume_uses_one_selected_local_root(self):
        builder = self.model_builder
        remote = SystemFile("release", 16, True)
        remote.add_child(SystemFile("payload.bin", 16, False, mtime_ns=1))
        builder.set_remote_files([remote])
        project = builder._ModelBuilder__build_effective_local_files

        for size, collision, allowed in ((None, False, True), (8, False, True),
                                         (16, False, False), (8, True, False)):
            with self.subTest(size=size, collision=collision):
                local = []
                if size is not None:
                    root = SystemFile("release", size, True)
                    leaf = SystemFile("payload.bin", size, False, mtime_ns=1)
                    leaf.has_staging_collision = collision
                    root.add_child(leaf)
                    local.append(root)
                builder.set_local_files(local)
                with patch.object(builder, "_ModelBuilder__build_effective_local_files", wraps=project) as build:
                    self.assertIs(builder.allows_saved_folder_resume("release"), allowed)
                    build.assert_called_once_with(only_file_id="release")

    def test_active_staging_overlay_keeps_coarse_matching_final_sibling_for_coverage(self):
        epoch = 1_786_400_003_000_000_000
        remote_fractional_mtime = epoch + 400_000_000

        def build(final_size=10, final_mtime=epoch, final_staging=False, collision=False,
                  progress_size=4):
            builder = ModelBuilder()
            remote_root = SystemFile("release", 30, True)
            remote_root.add_child(SystemFile("anchor.bin", 10, False, mtime_ns=epoch))
            remote_root.add_child(SystemFile(
                "final-sibling.bin", 10, False, mtime_ns=remote_fractional_mtime,
            ))
            remote_root.add_child(SystemFile("progress.bin", 10, False, mtime_ns=epoch + 1_000_000_000))

            local_root = SystemFile("release", 20 + progress_size, True)
            local_root.add_child(SystemFile("anchor.bin", 10, False, mtime_ns=epoch))
            final_sibling = SystemFile(
                "final-sibling.bin", final_size, False,
                is_staging=final_staging, mtime_ns=final_mtime,
            )
            final_sibling.has_staging_collision = collision
            local_root.add_child(final_sibling)
            local_root.add_child(SystemFile(
                "progress.bin", progress_size, False, is_staging=True,
            ))

            active_root = SystemFile("release", progress_size, True, is_staging=True)
            active_root.add_child(SystemFile("progress.bin", progress_size, False))
            status = LftpJobStatus(
                17, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "release", "",
            )
            status.total_transfer_state = LftpJobStatus.TransferState(
                progress_size, 10, progress_size * 10, 100, 2,
            )
            builder.set_remote_files([remote_root])
            builder.set_local_files([local_root])
            builder.set_active_files([active_root])
            builder.set_lftp_statuses([status])
            effective_root = builder._ModelBuilder__build_effective_local_files()["release"]
            effective_children = {child.name: child for child in effective_root.iter_children()}
            return builder, effective_children

        builder, effective_children = build()
        final_sibling = effective_children["final-sibling.bin"]
        self.assertFalse(final_sibling.is_staging)
        self.assertFalse(final_sibling.has_staging_collision)
        self.assertFalse(matches_exact_remote_leaf(
            SystemFile("final-sibling.bin", 10, False, mtime_ns=remote_fractional_mtime),
            final_sibling,
        ))
        release = builder.build_model().get_file("release")
        self.assertEqual(ModelFile.State.DOWNLOADING, release.state)
        self.assertFalse(release.complete_local_coverage)
        self.assertNotEqual(ModelFile.State.DOWNLOADED, release.state)

        complete_builder, complete_children = build(progress_size=10)
        self.assertIn("final-sibling.bin", complete_children)
        complete_builder.build_model()
        self.assertTrue(complete_builder.has_complete_local_coverage("release"))

        rejected = (
            ("different-second", 10, epoch + 1_000_000_000, False, False),
            ("size-mismatch", 9, epoch, False, False),
            ("missing-mtime", 10, None, False, False),
            ("malformed-mtime", 10, "unknown", False, False),
            ("distinct-fractional", 10, epoch + 700_000_000, False, False),
            ("staging-source", 10, epoch, True, False),
            ("collision-source", 10, epoch, False, True),
        )
        for name, size, mtime, is_staging, has_collision in rejected:
            with self.subTest(name=name):
                _, children = build(size, mtime, is_staging, has_collision)
                self.assertNotIn("final-sibling.bin", children)

    def test_active_staging_overlay_merges_queue_trusted_final_only_leaf_without_active_overlap(self):
        epoch = 1_700_000_000_000_000_000
        pair_id = "pair-a"
        file_id = ModelFile.build_file_id("release", pair_id)
        remote_root = SystemFile("release", 96, True, mtime_ns=epoch + 2_000_000_000)
        remote_root.path_pair_id = pair_id
        remote_checksum = SystemFile("final.bin", 64, False, mtime_ns=epoch + 123_456_789)
        remote_root.add_child(remote_checksum)
        remote_root.add_child(SystemFile("delta.bin", 32, False, mtime_ns=epoch))

        final_root = SystemFile("release", 80, True, mtime_ns=epoch)
        final_root.path_pair_id = pair_id
        final_leaf = SystemFile("final.bin", 64, False, mtime_ns=epoch)
        partial_delta = SystemFile("delta.bin", 16, False, is_staging=True, mtime_ns=epoch)
        final_root.add_child(final_leaf)
        final_root.add_child(partial_delta)

        active_root = SystemFile("release", 32, True, is_staging=True, mtime_ns=epoch)
        active_root.path_pair_id = pair_id
        active_delta = SystemFile("delta.bin", 32, False, mtime_ns=epoch)
        active_root.add_child(active_delta)

        builder = ModelBuilder()
        builder.set_remote_files([remote_root])
        builder.set_local_files([final_root])
        builder.set_active_files([active_root])

        self.assertFalse(prove_split_source(
            final_root, remote_root, None, inspect_split_source_presence(final_root),
        ).strict_final_leaf)
        self.assertEqual(("final.bin",), builder.get_trusted_final_leaf_paths(file_id))
        effective_root = builder._ModelBuilder__build_effective_local_files()[file_id]
        effective_children = {child.name: child for child in effective_root.iter_children()}

        self.assertIs(final_leaf, effective_children["final.bin"])
        self.assertEqual(32, effective_children["delta.bin"].size)
        self.assertTrue(effective_root.has_staging_origin)
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=32,
            policy={"default": "off", "rules": {"scan.authority": "info"}})
        self.addCleanup(collector.close)
        builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
        known_model = builder.build_model(diagnostic_target_root_ids=(file_id,))
        checksum_facts, = [
            row["details"]["split_candidate"] for row in self.__trace_entries(collector, True)
            if row["message"] == "input_arbitration_witness" and "split_candidate" in row["details"]
        ]
        self.assertFalse(checksum_facts["strict_verified"])
        self.assertTrue(checksum_facts["portable_queue_exclusion_match"])
        model_root = known_model.get_file(file_id)
        self.assertTrue(model_root.complete_local_coverage)
        self.assertEqual(ModelFile.State.DOWNLOADED, model_root.state)
        self.assertTrue(builder.has_complete_local_coverage(file_id))
        self.assertTrue(builder.has_verified_complete_staging_remote_identity(file_id))

        builder.set_unknown_local_path_pair_ids({pair_id})
        unknown_model = builder.build_model()
        self.assertIsNot(known_model, unknown_model)
        unknown_root = unknown_model.get_file(file_id)
        unknown_children = {child.name: child for child in unknown_root.get_children()}
        self.assertFalse(unknown_children["final.bin"].local_present)
        self.assertTrue(unknown_children["delta.bin"].local_present)
        self.assertFalse(unknown_root.complete_local_coverage)
        self.assertFalse(builder.has_complete_local_coverage(file_id))
        builder.set_unknown_local_path_pair_ids({pair_id})
        self.assertIs(unknown_model, builder.build_model())

    def test_active_staging_overlay_does_not_admit_untrusted_or_overlapping_final_only_leaf(self):
        epoch = 1_700_000_000_000_000_000
        remote_mtime = epoch + 123_456_789

        def build(
                *, local_size=64, local_mtime=epoch, local_staging=False,
                local_collision=False, local_is_dir=False, active_overlap=False,
                unknown_pair=False,
        ):
            pair_id = "pair-a"
            file_id = ModelFile.build_file_id("release", pair_id)
            remote_root = SystemFile("release", 96, True, mtime_ns=epoch + 2_000_000_000)
            remote_root.path_pair_id = pair_id
            remote_root.add_child(SystemFile("final.bin", 64, False, mtime_ns=remote_mtime))
            remote_root.add_child(SystemFile("delta.bin", 32, False, mtime_ns=epoch))

            local_root = SystemFile("release", local_size + 16, True, mtime_ns=epoch)
            local_root.path_pair_id = pair_id
            candidate = SystemFile(
                "final.bin", local_size, local_is_dir,
                is_staging=local_staging, mtime_ns=local_mtime,
            )
            candidate.has_staging_collision = local_collision
            local_root.add_child(candidate)
            local_root.add_child(SystemFile(
                "delta.bin", 16, False, is_staging=True, mtime_ns=epoch,
            ))

            active_root = SystemFile(
                "release", 32 + (64 if active_overlap else 0), True,
                is_staging=True, mtime_ns=epoch,
            )
            active_root.path_pair_id = pair_id
            active_root.add_child(SystemFile("delta.bin", 32, False, mtime_ns=epoch))
            if active_overlap:
                active_root.add_child(SystemFile(
                    "final.bin", 64, False, mtime_ns=remote_mtime,
                ))

            builder = ModelBuilder()
            builder.set_remote_files([remote_root])
            builder.set_local_files([local_root])
            builder.set_active_files([active_root])
            if unknown_pair:
                builder.set_unknown_local_path_pair_ids({pair_id})
            return builder, file_id

        rejected_candidates = (
            ("fractional-v-fractional", {"local_mtime": epoch + 600_000_000}),
            ("different-size", {"local_size": 63}),
            ("missing-mtime", {"local_mtime": None}),
            ("staging-source", {"local_staging": True}),
            ("collision-source", {"local_collision": True}),
            ("type-mismatch", {"local_is_dir": True}),
            ("unknown-pair", {"unknown_pair": True}),
        )
        for name, options in rejected_candidates:
            with self.subTest(name=name):
                builder, file_id = build(**options)
                effective_root = builder._ModelBuilder__build_effective_local_files()[file_id]
                effective_children = {child.name: child for child in effective_root.iter_children()}
                self.assertNotIn("final.bin", effective_children)
                self.assertEqual((), builder.get_trusted_final_leaf_paths(file_id))

        with self.subTest(name="active-overlap"):
            builder, file_id = build(active_overlap=True)
            effective_root = builder._ModelBuilder__build_effective_local_files()[file_id]
            checksum = next(
                child for child in effective_root.iter_children() if child.name == "final.bin"
            )
            self.assertTrue(checksum.is_staging)
            self.assertEqual(("final.bin",), builder.get_trusted_final_leaf_paths(file_id))

    def test_unknown_pair_split_merge_requires_current_bound_scan_and_remote_authority(self):
        pair_id = "pair-current"
        file_id = ModelFile.build_file_id("release", pair_id)
        epoch = 1_700_000_000_000_000_000
        remote_root = SystemFile("release", 96, True, mtime_ns=epoch + 2_000_000_000)
        remote_root.path_pair_id = pair_id
        remote_root.add_child(SystemFile("final.bin", 64, False, mtime_ns=epoch + 123_456_789))
        remote_root.add_child(SystemFile("delta.bin", 32, False, mtime_ns=epoch))

        local_root = SystemFile("release", 80, True, mtime_ns=epoch)
        local_root.path_pair_id = pair_id
        local_root.add_child(SystemFile("final.bin", 64, False, mtime_ns=epoch))
        local_root.add_child(SystemFile("delta.bin", 16, False, is_staging=True, mtime_ns=epoch))
        active_root = SystemFile("release", 32, True, is_staging=True, mtime_ns=epoch)
        active_root.path_pair_id = pair_id
        active_root.add_child(SystemFile("delta.bin", 32, False, mtime_ns=epoch))

        builder = ModelBuilder()
        builder.set_remote_files([remote_root])
        builder.set_unknown_local_path_pair_ids({pair_id})
        builder.adopt_local_root_scan_sources({file_id: (local_root, "scan-session-a", 17)})
        builder.set_active_files([active_root])

        def assert_not_admitted(model):
            root = model.get_file(file_id)
            children = {child.name: child for child in root.get_children()}
            self.assertFalse(children["final.bin"].local_present)
            self.assertTrue(children["delta.bin"].local_present)
            self.assertFalse(root.complete_local_coverage)
            self.assertFalse(builder.has_complete_local_coverage(
                file_id, local_scan_session="scan-session-a", local_scan_generation=17,
                reconciled_remote_path_pair_ids={"other-pair"},
            ))
            self.assertFalse(builder.has_verified_complete_staging_remote_identity(
                file_id, local_scan_session="scan-session-a", local_scan_generation=17,
                reconciled_remote_path_pair_ids={"other-pair"},
            ))

        assert_not_admitted(builder.build_model())
        admitted = builder.build_model(
            local_scan_session="scan-session-a", local_scan_generation=17,
            reconciled_remote_path_pair_ids={pair_id},
        )
        self.assertIs(admitted, builder.build_model(
            local_scan_session="scan-session-a", local_scan_generation=17,
            reconciled_remote_path_pair_ids={pair_id},
        ))
        root = admitted.get_file(file_id)
        children = {child.name: child for child in root.get_children()}
        self.assertTrue(children["final.bin"].local_present)
        self.assertTrue(children["delta.bin"].local_present)
        self.assertTrue(root.complete_local_coverage)
        self.assertTrue(builder.has_complete_local_coverage(
            file_id, local_scan_session="scan-session-a", local_scan_generation=17,
            reconciled_remote_path_pair_ids={pair_id},
        ))
        self.assertTrue(builder.has_verified_complete_staging_remote_identity(
            file_id, local_scan_session="scan-session-a", local_scan_generation=17,
            reconciled_remote_path_pair_ids={pair_id},
        ))
        self.assertFalse(prove_split_source(
            local_root, remote_root, None, inspect_split_source_presence(local_root),
        ).strict_final_leaf)

        for changed_context in (
                {},
                {"local_scan_session": "scan-session-b", "local_scan_generation": 17,
                 "reconciled_remote_path_pair_ids": {pair_id}},
                {"local_scan_session": "scan-session-a", "local_scan_generation": 18,
                 "reconciled_remote_path_pair_ids": {pair_id}},
                {"local_scan_session": "scan-session-a", "local_scan_generation": 17,
                 "reconciled_remote_path_pair_ids": {"other-pair"}},
        ):
            with self.subTest(context=changed_context):
                rebuilt = builder.build_model(**changed_context)
                self.assertIsNot(admitted, rebuilt)
                rebuilt_children = {
                    child.name: child for child in rebuilt.get_file(file_id).get_children()
                }
                self.assertFalse(rebuilt_children["final.bin"].local_present)
                self.assertTrue(rebuilt_children["delta.bin"].local_present)
                self.assertFalse(rebuilt.get_file(file_id).complete_local_coverage)
                self.assertFalse(builder.has_complete_local_coverage(file_id, **changed_context))
                self.assertFalse(builder.has_verified_complete_staging_remote_identity(
                    file_id, **changed_context,
                ))

        current_authority = {
            "local_scan_session": "scan-session-a",
            "local_scan_generation": 17,
            "reconciled_remote_path_pair_ids": {pair_id},
        }
        admitted = builder.build_model(**current_authority)
        self.assertTrue(admitted.get_file(file_id).complete_local_coverage)
        builder.adopt_local_root_scan_sources({})
        self.assertTrue(builder.has_changes())
        proof_removed = builder.build_model(**current_authority)
        self.assertFalse(proof_removed.get_file(file_id).complete_local_coverage)
        self.assertFalse(builder.has_complete_local_coverage(file_id, **current_authority))
        self.assertFalse(builder.has_verified_complete_staging_remote_identity(
            file_id, **current_authority,
        ))

        builder.adopt_local_root_scan_sources({
            file_id: (local_root, "scan-session-a", 17),
        })
        self.assertTrue(builder.has_changes())
        rebound = builder.build_model(**current_authority)
        self.assertTrue(rebound.get_file(file_id).complete_local_coverage)

        replacement = SystemFile("release", 80, True, mtime_ns=epoch + 1)
        replacement.path_pair_id = pair_id
        replacement.add_child(SystemFile("final.bin", 64, False, mtime_ns=epoch))
        replacement.add_child(SystemFile("delta.bin", 16, False, is_staging=True, mtime_ns=epoch))
        builder.set_local_files([replacement])
        source_mismatch = builder.build_model(**current_authority)
        source_children = {
            child.name: child for child in source_mismatch.get_file(file_id).get_children()
        }
        self.assertFalse(source_children["final.bin"].local_present)
        self.assertTrue(source_children["delta.bin"].local_present)
        self.assertFalse(source_mismatch.get_file(file_id).complete_local_coverage)
        self.assertFalse(builder.has_complete_local_coverage(file_id, **current_authority))
        self.assertFalse(builder.has_verified_complete_staging_remote_identity(
            file_id, **current_authority,
        ))

    def test_unknown_pair_addition_preserves_idle_and_unrelated_cached_models(self):
        idle_builder = ModelBuilder()
        idle_cached_model = idle_builder.build_model()
        idle_builder.set_unknown_local_path_pair_ids({"idle-pair"})
        self.assertIs(idle_cached_model, idle_builder.build_model())

        pair_id = "pair-local"
        remote_root = SystemFile("release", 10, True)
        remote_root.path_pair_id = pair_id
        remote_root.add_child(SystemFile("file.bin", 10, False))
        local_root = SystemFile("release", 10, True)
        local_root.path_pair_id = pair_id
        local_root.add_child(SystemFile("file.bin", 10, False))
        active_root = SystemFile("release", 5, True, is_staging=True)
        active_root.path_pair_id = pair_id
        active_root.add_child(SystemFile("partial.bin", 5, False, is_staging=True))
        unrelated_builder = ModelBuilder()
        unrelated_builder.set_remote_files([remote_root])
        unrelated_builder.set_local_files([local_root])
        unrelated_builder.set_active_files([active_root])
        unrelated_cached_model = unrelated_builder.build_model()
        unrelated_builder.set_unknown_local_path_pair_ids({"different-pair"})
        self.assertIs(unrelated_cached_model, unrelated_builder.build_model())

    def test_active_split_root_projects_final_only_bytes_omitted_by_staging_overlay(self):
        remote_root = SystemFile("sample-directory", 40, True)
        remote_root.add_child(SystemFile("anchor.zero", 0, False))
        remote_nested = SystemFile("nested", 40, True)
        remote_nested.add_child(SystemFile("delta.bin", 40, False))
        remote_root.add_child(remote_nested)
        final_root = SystemFile("sample-directory", 60, True)
        final_root.add_child(SystemFile("anchor.zero", 0, False))
        final_root.add_child(SystemFile("local-only.bin", 60, False))
        active_root = SystemFile("sample-directory", 31, True, is_staging=True)
        active_nested = SystemFile("nested", 31, True, is_staging=True)
        active_nested.add_child(SystemFile("delta.bin", 31, False, is_staging=True))
        active_root.add_child(active_nested)
        status = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "sample-directory", "")
        status.total_transfer_state = LftpJobStatus.TransferState(31, 40, 78, 1, 9)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([final_root])
        self.model_builder.set_active_files([active_root])
        self.model_builder.set_lftp_statuses([status])

        model_file = self.model_builder.build_model().get_file("sample-directory")

        self.assertEqual((40, 31), (model_file.remote_size, model_file.transferred_size))
        self.assertEqual((100, 91), (model_file.display_size_total, model_file.display_transferred_size))

    def test_active_duplicate_of_verified_split_leaf_retains_collision_without_double_counting(self):
        mtime_ns = 1786400003000000000
        remote_root = SystemFile("release", 38, True)
        remote_root.add_child(SystemFile("E06.mkv", 10, False, mtime_ns=mtime_ns))
        remote_root.add_child(SystemFile("E07.mkv", 7, False))
        remote_nested = SystemFile("nested", 11, True)
        remote_nested.add_child(SystemFile("E06.mkv", 11, False))
        remote_root.add_child(remote_nested)
        remote_root.add_child(SystemFile("missing.mkv", 10, False))

        existing_root = SystemFile("release", 28, True)
        existing_root.add_child(SystemFile("E06.mkv", 10, False, mtime_ns=mtime_ns))
        existing_root.add_child(SystemFile("E07.mkv", 7, False, is_staging=True))
        existing_nested = SystemFile("nested", 11, True, is_staging=True)
        existing_nested.add_child(SystemFile("E06.mkv", 11, False, is_staging=True))
        existing_root.add_child(existing_nested)

        active_root = SystemFile("release", 28, True)
        active_root.add_child(SystemFile("E06.mkv", 10, False))
        active_root.add_child(SystemFile("E07.mkv", 7, False))
        active_nested = SystemFile("nested", 11, True)
        active_nested.add_child(SystemFile("E06.mkv", 11, False))
        active_root.add_child(active_nested)
        running_status = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "release", "")
        running_status.total_transfer_state = LftpJobStatus.TransferState(18, 38, 47, 100, 1)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([existing_root])
        self.model_builder.set_active_files([active_root])
        self.model_builder.set_lftp_statuses([running_status])

        effective_root = self.model_builder._ModelBuilder__build_effective_local_files()["release"]
        effective_e06 = next(child for child in effective_root.iter_children() if child.name == "E06.mkv")
        release = self.model_builder.build_model().get_file("release")

        self.assertTrue(effective_e06.has_staging_collision)
        self.assertEqual(18, release.transferred_size)
        self.assertNotEqual(ModelFile.State.DOWNLOADED, release.state)
        self.assertFalse(self.model_builder.has_complete_local_coverage("release"))

    def test_nested_verified_equivalent_final_and_staging_leaf_reconciles_without_collision(self):
        mtime_ns = 1786400003000000000
        remote_root = SystemFile("release", 10, True)
        remote_nested = SystemFile("nested", 10, True)
        remote_nested.add_child(SystemFile("episode.mkv", 10, False, mtime_ns=mtime_ns))
        remote_root.add_child(remote_nested)
        local_root = SystemFile("release", 10, True)
        local_nested = SystemFile("nested", 10, True)
        local_episode = SystemFile("episode.mkv", 10, False, mtime_ns=mtime_ns)
        local_episode.has_staging_collision = True
        local_nested.add_child(local_episode)
        local_root.add_child(local_nested)
        active_root = SystemFile("release", 10, True)
        active_nested = SystemFile("nested", 10, True)
        active_nested.add_child(SystemFile("episode.mkv", 10, False, mtime_ns=mtime_ns))
        active_root.add_child(active_nested)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_active_files([active_root])

        effective_root = self.model_builder._ModelBuilder__build_effective_local_files()["release"]
        effective_leaf = next(child for child in next(effective_root.iter_children()).iter_children())

        self.assertFalse(effective_leaf.has_staging_collision)
        self.assertFalse(self.model_builder.has_unresolved_staging_collision("release"))
        self.assertTrue(self.model_builder.has_complete_local_coverage("release"))
        release = self.model_builder.build_model().get_file("release")
        self.assertTrue(release.complete_local_coverage)
        self.assertTrue(release.get_children()[0].complete_local_coverage)

    def test_nested_same_size_different_mtime_staging_leaf_remains_unresolved_collision(self):
        mtime_ns = 1786400003000000000
        remote_root = SystemFile("release", 10, True)
        remote_nested = SystemFile("nested", 10, True)
        remote_nested.add_child(SystemFile("episode.mkv", 10, False, mtime_ns=mtime_ns))
        remote_root.add_child(remote_nested)
        local_root = SystemFile("release", 10, True)
        local_nested = SystemFile("nested", 10, True)
        local_episode = SystemFile("episode.mkv", 10, False, mtime_ns=mtime_ns)
        local_episode.has_staging_collision = True
        local_nested.add_child(local_episode)
        local_root.add_child(local_nested)
        active_root = SystemFile("release", 10, True)
        active_nested = SystemFile("nested", 10, True)
        active_nested.add_child(SystemFile("episode.mkv", 10, False, mtime_ns=mtime_ns + 1_000_000_000))
        active_root.add_child(active_nested)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_active_files([active_root])
        status = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "release", "")
        status.total_transfer_state = LftpJobStatus.TransferState(10, 10, 100, 1, 0)
        self.model_builder.set_lftp_statuses([status])

        effective_root = self.model_builder._ModelBuilder__build_effective_local_files()["release"]
        effective_leaf = next(child for child in next(effective_root.iter_children()).iter_children())

        self.assertTrue(effective_leaf.has_staging_collision)
        self.assertTrue(self.model_builder.has_unresolved_staging_collision("release"))
        self.assertFalse(self.model_builder.has_complete_local_coverage("release"))
        built_model = self.model_builder.build_model()
        release = built_model.get_file("release")
        self.assertEqual((10, 10), (release.remote_size, release.transferred_size))
        self.assertFalse(release.complete_local_coverage)
        self.assertFalse(release.get_children()[0].complete_local_coverage)
        self.assertNotEqual(ModelFile.State.DOWNLOADED, release.state)

        self.assertEqual({"release"}, self.model_builder.get_unresolved_staging_collision_file_ids())
        self.assertEqual({"release"}, self.model_builder.get_terminalizable_staging_collision_file_ids())
        self.assertFalse(self.model_builder.has_verified_staging_collision_remote_identity("release"))
        self.assertFalse(self.model_builder.has_changes())
        self.assertIs(built_model, self.model_builder.build_model())

    def test_staging_root_aggregate_without_children_is_not_presentation_complete(self):
        remote_root = SystemFile("release", 10, True)
        remote_root.add_child(SystemFile("episode.mkv", 10, False))
        staging_root = SystemFile("release", 10, True, is_staging=True)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([staging_root])

        release = self.model_builder.build_model().get_file("release")

        self.assertEqual(ModelFile.State.DEFAULT, release.state)
        self.assertTrue(self.model_builder.has_complete_local_coverage("release"))
        self.assertFalse(release.complete_local_coverage)
        self.assertEqual("default", Controller._model_record_visible_state(release))

    def test_rendered_local_origin_preserves_collision_and_sidecar_distinctions_by_pair(self):
        local_roots = []
        remote_roots = []
        for pair in ("final", "staged", "collision"):
            for roots in (local_roots, remote_roots):
                root = SystemFile("shared", 10, True)
                root.path_pair_id = pair
                nested = SystemFile("nested", 10, True)
                leaf = SystemFile("payload.bin", 10)
                if roots is local_roots:
                    nested.is_staging = pair != "final"
                    leaf.status_sidecar_ready = pair == "final"
                    leaf.has_staging_collision = pair == "collision"
                nested.add_child(leaf)
                root.add_child(nested)
                roots.append(root)

        self.model_builder.set_local_files(local_roots)
        self.model_builder.set_remote_files(remote_roots)
        model = self.model_builder.build_model()
        expected_origins = {
            ModelFile.build_file_id("shared", pair): origin
            for pair, origin in (("final", "final"), ("staged", "staging"), ("collision", "staging"))
        }
        collision_id = ModelFile.build_file_id("shared", "collision")
        self.assertEqual(set(expected_origins), model.get_file_ids())
        self.assertEqual(expected_origins, model._model_builder_candidate_local_source_origins)
        self.assertEqual({collision_id}, self.model_builder.get_unresolved_staging_collision_file_ids())
        self.assertEqual({collision_id}, self.model_builder.get_terminalizable_staging_collision_file_ids())

    def test_terminal_collision_identity_accepts_fractional_remote_mtime_at_portable_second(self):
        remote_mtime_ns = 1786400003000000100
        remote_root = SystemFile("release", 10, True)
        remote_root.add_child(SystemFile("episode.mkv", 10, False, mtime_ns=remote_mtime_ns))
        local_root = SystemFile("release", 10, True)
        local_leaf = SystemFile(
            "episode.mkv",
            10,
            False,
            mtime_ns=remote_mtime_ns - 100,
        )
        local_leaf.has_staging_collision = True
        local_root.add_child(local_leaf)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

        self.model_builder.build_model()

        self.assertEqual({"release"}, self.model_builder.get_terminalizable_staging_collision_file_ids())
        self.assertTrue(self.model_builder.has_verified_staging_collision_remote_identity("release"))

    def test_terminal_collision_identity_checks_active_leaf_at_portable_second(self):
        remote_mtime_ns = 1786400003000000100
        remote_root = SystemFile("release", 10, True)
        remote_root.add_child(SystemFile("episode.mkv", 10, False, mtime_ns=remote_mtime_ns))
        local_root = SystemFile("release", 10, True)
        local_leaf = SystemFile("episode.mkv", 10, False, mtime_ns=remote_mtime_ns)
        local_leaf.has_staging_collision = True
        local_root.add_child(local_leaf)

        for active_mtime_ns, expected in (
            (remote_mtime_ns - 100, True),
            (remote_mtime_ns + 1_000_000_000, False),
        ):
            with self.subTest(expected=expected):
                active_root = SystemFile("release", 10, True)
                active_root.add_child(SystemFile(
                    "episode.mkv", 10, False, mtime_ns=active_mtime_ns
                ))
                self.model_builder.set_remote_files([remote_root])
                self.model_builder.set_local_files([local_root])
                self.model_builder.set_active_files([active_root])
                self.model_builder.build_model()

                self.assertTrue(
                    self.model_builder.has_verified_staging_collision_remote_identity("release")
                    is expected
                )

    def test_retired_collision_model_proof_skips_only_the_exact_retired_leaf(self):
        stamp = 1_786_400_003_000_000_000
        paths = ("volume/retired.bin", "volume/.claim", "volume/.claim.json")
        for remaining_is_current in (True, False):
            with self.subTest(remaining_is_current=remaining_is_current):
                remote = SystemFile("release", 20, True)
                remote_volume = SystemFile("volume", 20, True)
                remote_volume.add_child(SystemFile("retired.bin", 10, mtime_ns=stamp))
                remote_volume.add_child(SystemFile("remaining.bin", 10, mtime_ns=stamp))
                remote.add_child(remote_volume)
                local = SystemFile("release", 10, True)
                local_volume = SystemFile("volume", 10, True)
                remaining = SystemFile("remaining.bin", 10, mtime_ns=stamp if remaining_is_current else stamp * 2)
                remaining.has_staging_collision = True
                local_volume.add_child(remaining)
                local.add_child(local_volume)
                self.model_builder.set_remote_files([remote])
                self.model_builder.set_local_files([local])
                self.model_builder.build_model()

                verified = self.model_builder.has_verified_staging_collision_remote_identity
                self.assertFalse(verified("release", claimed_paths=paths))
                self.model_builder.request_rebuild()
                self.assertEqual(remaining_is_current, verified("release", claimed_paths=paths, retired_original=True))

    def test_same_second_different_raw_mtime_is_not_trusted_as_remote_final_leaf(self):
        remote_root = SystemFile("release", 10, True)
        remote_root.add_child(SystemFile("movie.mkv", 10, False, mtime_ns=1786400003000000100))
        local_root = SystemFile("release", 10, True)
        local_root.add_child(SystemFile("movie.mkv", 10, False, mtime_ns=1786400003000000900))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

        self.model_builder.build_model()

        self.assertEqual((), self.model_builder.get_trusted_final_leaf_paths("release"))

    def test_active_only_extra_bytes_cannot_complete_partial_split_root_directory(self):
        mtime_ns = 1786400003000000000
        remote_root = SystemFile("release", 20, True)
        remote_root.add_child(SystemFile("E06.mkv", 10, False, mtime_ns=mtime_ns))
        remote_root.add_child(SystemFile("E07.mkv", 10, False))
        local_root = SystemFile("release", 15, True)
        local_root.add_child(SystemFile("E06.mkv", 10, False, mtime_ns=mtime_ns))
        local_root.add_child(SystemFile("E07.mkv", 5, False, is_staging=True))
        active_root = SystemFile("release", 10, True)
        active_root.add_child(SystemFile("E07.mkv", 5, False))
        active_root.add_child(SystemFile("x", 5, False))
        running_status = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "release", "")
        running_status.total_transfer_state = LftpJobStatus.TransferState(5, 20, 25, 100, 1)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_active_files([active_root])
        self.model_builder.set_lftp_statuses([running_status])

        release = self.model_builder.build_model().get_file("release")

        self.assertEqual(20, release.local_size)
        self.assertEqual(15, release.transferred_size)
        self.assertEqual(ModelFile.State.DOWNLOADING, release.state)
        self.assertFalse(self.model_builder.has_complete_local_coverage("release"))

    def test_active_only_staging_extra_rejects_complete_split_root_coverage(self):
        mtime_ns = 1786400003000000000
        remote_root = SystemFile("release", 20, True)
        remote_root.add_child(SystemFile("E06.mkv", 10, False, mtime_ns=mtime_ns))
        remote_root.add_child(SystemFile("E07.mkv", 10, False))
        local_root = SystemFile("release", 20, True)
        local_root.add_child(SystemFile("E06.mkv", 10, False, mtime_ns=mtime_ns))
        local_root.add_child(SystemFile("E07.mkv", 10, False, is_staging=True))
        active_root = SystemFile("release", 15, True)
        active_root.add_child(SystemFile("E07.mkv", 10, False))
        active_root.add_child(SystemFile("x", 5, False))
        running_status = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "release", "")
        running_status.total_transfer_state = LftpJobStatus.TransferState(10, 20, 50, 100, 1)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_active_files([active_root])
        self.model_builder.set_lftp_statuses([running_status])

        release = self.model_builder.build_model().get_file("release")

        self.assertEqual(ModelFile.State.DOWNLOADING, release.state)
        self.assertFalse(self.model_builder.has_complete_local_coverage("release"))

    def test_final_only_extra_does_not_reject_complete_split_root_coverage(self):
        mtime_ns = 1786400003000000000
        remote_root = SystemFile("release", 20, True)
        remote_root.add_child(SystemFile("E06.mkv", 10, False, mtime_ns=mtime_ns))
        remote_root.add_child(SystemFile("E07.mkv", 10, False))
        local_root = SystemFile("release", 25, True)
        local_root.add_child(SystemFile("E06.mkv", 10, False, mtime_ns=mtime_ns))
        local_root.add_child(SystemFile("E07.mkv", 10, False, is_staging=True))
        local_root.add_child(SystemFile("notes.txt", 5, False))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

        self.assertTrue(self.model_builder.has_complete_local_coverage("release"))

    def test_presentation_coverage_ignores_unmatched_staging_extra(self):
        remote_root = SystemFile("sample-directory", 20, True)
        remote_root.add_child(SystemFile("part-a.bin", 10, False))
        remote_root.add_child(SystemFile("part-b.bin", 10, False))
        local_root = SystemFile("sample-directory", 21, True)
        local_root.add_child(SystemFile("part-a.bin", 10, False))
        local_root.add_child(SystemFile("part-b.bin", 10, False, is_staging=True))
        local_root.add_child(SystemFile("unmatched.tmp", 1, False, is_staging=True))

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

        release = self.model_builder.build_model().get_file("sample-directory")

        self.assertTrue(release.complete_local_coverage)
        self.assertEqual(ModelFile.State.DEFAULT, release.state)
        self.assertEqual("downloaded", Controller._model_record_visible_state(release))
        self.assertFalse(self.model_builder.has_complete_local_coverage("sample-directory"))
        self.assertFalse(
            self.model_builder.has_verified_complete_staging_remote_identity("sample-directory")
        )

    def test_active_file_type_mismatch_preserves_remote_matching_final_directory_shape(self):
        mtime_ns = 1786400003000000000
        remote_root = SystemFile("release", 15, True)
        remote_payload = SystemFile("payload", 10, True)
        remote_payload.add_child(SystemFile("complete.mkv", 10, False, mtime_ns=mtime_ns))
        remote_root.add_child(remote_payload)
        remote_root.add_child(SystemFile("progress", 5, False))
        local_root = SystemFile("release", 15, True)
        local_payload = SystemFile("payload", 10, True)
        local_payload.add_child(SystemFile("complete.mkv", 10, False, mtime_ns=mtime_ns))
        local_root.add_child(local_payload)
        local_root.add_child(SystemFile("progress", 5, False, is_staging=True))
        active_root = SystemFile("release", 15, True)
        active_root.add_child(SystemFile("payload", 10, False))
        active_root.add_child(SystemFile("progress", 5, False))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_active_files([active_root])

        effective_root = self.model_builder._ModelBuilder__build_effective_local_files()["release"]
        effective_payload = next(child for child in effective_root.iter_children() if child.name == "payload")
        release = self.model_builder.build_model().get_file("release")

        self.assertTrue(effective_payload.is_dir)
        self.assertTrue(effective_payload.has_staging_collision)
        self.assertTrue(next(child for child in release.get_children() if child.name == "payload").is_dir)

    def test_active_directory_type_mismatch_preserves_remote_matching_final_file_shape(self):
        mtime_ns = 1786400003000000000
        remote_root = SystemFile("release", 15, True)
        remote_root.add_child(SystemFile("payload", 10, False, mtime_ns=mtime_ns))
        remote_root.add_child(SystemFile("progress", 5, False))
        local_root = SystemFile("release", 15, True)
        local_root.add_child(SystemFile("payload", 10, False, mtime_ns=mtime_ns))
        local_root.add_child(SystemFile("progress", 5, False, is_staging=True))
        active_root = SystemFile("release", 15, True)
        active_payload = SystemFile("payload", 10, True)
        active_payload.add_child(SystemFile("staged.mkv", 10, False))
        active_root.add_child(active_payload)
        active_root.add_child(SystemFile("progress", 5, False))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_active_files([active_root])

        effective_root = self.model_builder._ModelBuilder__build_effective_local_files()["release"]
        effective_payload = next(child for child in effective_root.iter_children() if child.name == "payload")
        release = self.model_builder.build_model().get_file("release")

        self.assertFalse(effective_payload.is_dir)
        self.assertTrue(effective_payload.has_staging_collision)
        self.assertFalse(next(child for child in release.get_children() if child.name == "payload").is_dir)

    def test_active_root_file_type_mismatch_preserves_split_final_directory_shape(self):
        mtime_ns = 1786400003000000000
        remote_root = SystemFile("release", 15, True)
        remote_root.add_child(SystemFile("complete.mkv", 10, False, mtime_ns=mtime_ns))
        remote_root.add_child(SystemFile("progress", 5, False))
        local_root = SystemFile("release", 15, True)
        local_root.add_child(SystemFile("complete.mkv", 10, False, mtime_ns=mtime_ns))
        local_root.add_child(SystemFile("progress", 5, False, is_staging=True))
        active_root = SystemFile("release", 15, False)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_active_files([active_root])

        effective_root = self.model_builder._ModelBuilder__build_effective_local_files()["release"]
        release = self.model_builder.build_model().get_file("release")

        self.assertTrue(effective_root.is_dir)
        self.assertTrue(effective_root.has_staging_collision)
        self.assertTrue(release.is_dir)
        self.assertNotEqual(ModelFile.State.DOWNLOADED, release.state)
        self.assertFalse(self.model_builder.has_complete_local_coverage("release"))

    def test_active_root_directory_type_mismatch_preserves_collided_final_file_shape(self):
        mtime_ns = 1786400003000000000
        remote_root = SystemFile("release", 10, False, mtime_ns=mtime_ns)
        local_root = SystemFile("release", 10, False, mtime_ns=mtime_ns)
        local_root.has_staging_collision = True
        active_root = SystemFile("release", 10, True)
        active_root.add_child(SystemFile("staged.mkv", 10, False))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_active_files([active_root])

        effective_root = self.model_builder._ModelBuilder__build_effective_local_files()["release"]
        release = self.model_builder.build_model().get_file("release")

        self.assertFalse(effective_root.is_dir)
        self.assertTrue(effective_root.has_staging_collision)
        self.assertFalse(release.is_dir)
        self.assertNotEqual(ModelFile.State.DOWNLOADED, release.state)
        self.assertFalse(self.model_builder.has_complete_local_coverage("release"))

    def test_root_collision_blocks_all_children_downloaded_promotion(self):
        mtime_ns = 1786400003000000000
        remote_root = SystemFile("release", 20, True)
        remote_root.add_child(SystemFile("E06.mkv", 10, False, mtime_ns=mtime_ns))
        remote_root.add_child(SystemFile("E07.mkv", 10, False))
        local_root = SystemFile("release", 20, True)
        local_root.add_child(SystemFile("E06.mkv", 10, False, mtime_ns=mtime_ns))
        local_root.add_child(SystemFile("E07.mkv", 10, False))
        local_root.has_staging_collision = True
        active_root = SystemFile("release", 20, False)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_active_files([active_root])

        release = self.model_builder.build_model().get_file("release")
        children = {child.name: child for child in release.get_children()}

        self.assertEqual((20, 20), (release.remote_size, release.transferred_size))
        self.assertEqual(ModelFile.State.DEFAULT, release.state)
        self.assertFalse(release.complete_local_coverage)
        self.assertFalse(children["E06.mkv"].complete_local_coverage)
        self.assertFalse(children["E07.mkv"].complete_local_coverage)
        self.assertEqual("stopped", Controller._model_record_visible_state(release))
        self.assertEqual(ModelFile.State.DOWNLOADED, children["E06.mkv"].state)
        self.assertEqual(ModelFile.State.DOWNLOADED, children["E07.mkv"].state)
        self.assertNotEqual(ModelFile.State.DOWNLOADED, release.state)
        self.assertFalse(self.model_builder.has_complete_local_coverage("release"))

    def test_split_root_does_not_trust_stale_final_leaf_by_name_or_size_alone(self):
        remote_stamp = datetime(2026, 8, 11, 12, 0, 0)
        stale_stamp = datetime(2026, 8, 10, 12, 0, 0)
        remote_root = SystemFile("release", 200, True)
        remote_root.add_child(SystemFile(
            "E06.mkv", 100, False, time_modified=remote_stamp, mtime_ns=2000000000
        ))
        remote_root.add_child(SystemFile("E07.mkv", 100, False, time_modified=remote_stamp))
        local_root = SystemFile("release", 120, True)
        local_root.add_child(SystemFile(
            "E06.mkv", 100, False, time_modified=stale_stamp, mtime_ns=3000000000
        ))
        local_root.add_child(SystemFile("E07.mkv", 20, False, is_staging=True))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

        self.assertEqual((), self.model_builder.get_trusted_final_leaf_paths("release"))

    def test_ordinary_final_directory_excludes_only_unchanged_remote_leaf_before_staging_exists(self):
        stamp = datetime(2026, 8, 11, 12, 0, 0)
        remote_root = SystemFile("release", 200, True)
        remote_root.add_child(SystemFile("E06.mkv", 100, False, time_modified=stamp, mtime_ns=4))
        remote_root.add_child(SystemFile("E07.mkv", 100, False, time_modified=stamp, mtime_ns=5))
        local_root = SystemFile("release", 100, True)
        local_root.add_child(SystemFile("E06.mkv", 100, False, time_modified=stamp, mtime_ns=4))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

        # The initial Queue has no staging subtree yet: exclude only the
        # matching final leaf and leave the remote-only delta downloadable.
        self.assertEqual(("E06.mkv",), self.model_builder.get_trusted_final_leaf_paths("release"))

    def test_queue_exclusion_rejects_fixture_shaped_fractional_final_mtimes(self):
        """A same-second but fractional Final scan must fail closed for Queue.

        The representative Incoming fixture has 238 ordinary trusted leaves
        plus a quoted/bracketed name and a nested semicolon name.  Its remote
        and Final files are created independently, so they can share epoch
        seconds while retaining different fractional mtimes.  Those leaves
        are not safe exact exclusions unless the Final mtime is whole-second
        aligned (the LFTP portability allowance) or exactly equals remote.
        """
        base_mtime_ns = 1_788_989_138_000_000_000
        relative_paths = ["trusted/leaf-{:03d}.bin".format(index) for index in range(1, 239)]
        relative_paths.extend((
            "trusted/odd ' space [brackets].bin",
            "trusted/nested/semicolon;name.bin",
        ))

        remote_root = SystemFile("Incoming", len(relative_paths) * 8192, True)
        local_root = SystemFile("Incoming", len(relative_paths) * 8192, True)

        def add_leaf(root: SystemFile, relative_path: str, mtime_ns: int) -> None:
            parent = root
            parts = relative_path.split("/")
            for part in parts[:-1]:
                existing = next((child for child in parent.iter_children() if child.name == part), None)
                if existing is None:
                    existing = SystemFile(part, 0, True)
                    parent.add_child(existing)
                parent = existing
            parent.add_child(SystemFile(parts[-1], 8192, False, mtime_ns=mtime_ns))

        for index, relative_path in enumerate(relative_paths):
            # Both values lie in the same epoch second, but neither is exact
            # and the Final value is deliberately not whole-second aligned.
            add_leaf(remote_root, relative_path, base_mtime_ns + 100_000 + index)
            add_leaf(local_root, relative_path, base_mtime_ns + 600_000 + index)

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

        self.assertEqual((), self.model_builder.get_trusted_final_leaf_paths("Incoming"))

    def test_queue_exclusion_rejects_changed_uncertain_or_colliding_final_leaf(self):
        base_mtime_ns = 1_786_400_003_000_000_000

        def queue_paths(remote_child: SystemFile, local_child: SystemFile) -> tuple[str, ...]:
            builder = ModelBuilder()
            remote_root = SystemFile("release", remote_child.size, True)
            remote_root.add_child(remote_child)
            local_root = SystemFile("release", local_child.size, True)
            local_root.add_child(local_child)
            builder.set_remote_files([remote_root])
            builder.set_local_files([local_root])
            return builder.get_trusted_final_leaf_paths("release")

        cases = (
            (
                "changed size",
                SystemFile("changed.mkv", 101, False, mtime_ns=base_mtime_ns + 100),
                SystemFile("changed.mkv", 100, False, mtime_ns=base_mtime_ns),
            ),
            (
                "changed whole second",
                SystemFile("changed-second.mkv", 100, False, mtime_ns=base_mtime_ns + 1_000_000_000),
                SystemFile("changed-second.mkv", 100, False, mtime_ns=base_mtime_ns),
            ),
            (
                "missing mtime",
                SystemFile("missing-mtime.mkv", 100, False, mtime_ns=base_mtime_ns),
                SystemFile("missing-mtime.mkv", 100, False),
            ),
            (
                "type mismatch",
                SystemFile("type-mismatch", 100, True),
                SystemFile("type-mismatch", 100, False, mtime_ns=base_mtime_ns),
            ),
        )
        for name, remote_child, local_child in cases:
            with self.subTest(name=name):
                self.assertEqual((), queue_paths(remote_child, local_child))

        remote_child = SystemFile("collision.mkv", 100, False, mtime_ns=base_mtime_ns + 100)
        local_child = SystemFile("collision.mkv", 100, False, mtime_ns=base_mtime_ns)
        local_child.has_staging_collision = True
        self.assertEqual((), queue_paths(remote_child, local_child))

    def test_queue_exclusion_fails_closed_for_unknown_retained_pair_and_restores_after_rescan(self):
        base_mtime_ns = 1_786_400_003_000_000_000

        for path_pair_id in ("pair-a", None):
            with self.subTest(path_pair_id=path_pair_id):
                builder = ModelBuilder()
                remote_root = SystemFile("release", 100, True, mtime_ns=base_mtime_ns)
                remote_root.add_child(SystemFile(
                    "existing.mkv", 100, False, mtime_ns=base_mtime_ns + 100,
                ))
                local_root = SystemFile("release", 100, True, mtime_ns=base_mtime_ns)
                local_root.add_child(SystemFile(
                    "existing.mkv", 100, False, mtime_ns=base_mtime_ns,
                ))
                remote_root.path_pair_id = path_pair_id
                local_root.path_pair_id = path_pair_id
                file_id = ModelFile.build_file_id("release", path_pair_id)
                builder.set_remote_files([remote_root])
                builder.set_local_files([local_root])

                # The updater's single unknown-pair overlay represents a
                # failed/incomplete local or joint scan while retained source
                # snapshots remain in the builder's source buckets.
                builder.set_unknown_local_path_pair_ids({path_pair_id})
                builder.build_model()
                self.assertEqual((), builder.get_trusted_final_leaf_paths(file_id))

                # Clearing that overlay is the authoritative rescan outcome;
                # the same retained roots are then eligible for Queue again.
                builder.set_unknown_local_path_pair_ids(set())
                self.assertEqual(("existing.mkv",), builder.get_trusted_final_leaf_paths(file_id))

    def test_split_root_does_not_trust_same_name_final_leaf_with_changed_size(self):
        stamp = datetime(2026, 8, 11, 12, 0, 0)
        remote_root = SystemFile("release", 220, True)
        remote_root.add_child(SystemFile("E06.mkv", 120, False, time_modified=stamp, mtime_ns=5))
        remote_root.add_child(SystemFile("E07.mkv", 100, False, time_modified=stamp))
        local_root = SystemFile("release", 120, True)
        local_root.add_child(SystemFile("E06.mkv", 100, False, time_modified=stamp, mtime_ns=5))
        local_root.add_child(SystemFile("E07.mkv", 20, False, is_staging=True))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

        self.assertEqual((), self.model_builder.get_trusted_final_leaf_paths("release"))

    def test_split_root_collision_leaf_is_not_added_to_staged_progress(self):
        stamp = datetime(2026, 8, 11, 12, 0, 0)
        remote_root = SystemFile("release", 200, True)
        remote_root.add_child(SystemFile("E06.mkv", 100, False, time_modified=stamp, mtime_ns=6))
        remote_root.add_child(SystemFile("E07.mkv", 100, False, time_modified=stamp))
        local_root = SystemFile("release", 170, True)
        local_e06 = SystemFile("E06.mkv", 100, False, time_modified=stamp, mtime_ns=6)
        local_e06.has_staging_collision = True
        local_root.add_child(local_e06)
        local_root.add_child(SystemFile("E07.mkv", 70, False, is_staging=True))
        running_status = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "release", "")
        running_status.total_transfer_state = LftpJobStatus.TransferState(70, 200, 35, 100, 3)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_lftp_statuses([running_status])

        release = self.model_builder.build_model().get_file("release")

        self.assertEqual(70, release.transferred_size)
        self.assertEqual(35, release.download_progress)
        self.assertEqual((), self.model_builder.get_trusted_final_leaf_paths("release"))

    def test_split_root_type_collision_leaf_is_not_trusted_or_added_to_progress(self):
        stamp = datetime(2026, 8, 11, 12, 0, 0)
        remote_root = SystemFile("release", 200, True)
        remote_root.add_child(SystemFile("E06.mkv", 100, False, time_modified=stamp, mtime_ns=7))
        remote_root.add_child(SystemFile("E07.mkv", 100, False, time_modified=stamp))
        local_root = SystemFile("release", 170, True)
        final_e06 = SystemFile("E06.mkv", 100, False, time_modified=stamp, mtime_ns=7)
        # LocalScanner sets this when an incompatible staging directory named
        # E06.mkv is retained beside the final file.
        final_e06.has_staging_collision = True
        local_root.add_child(final_e06)
        local_root.add_child(SystemFile("E07.mkv", 70, False, is_staging=True))
        running_status = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "release", "")
        running_status.total_transfer_state = LftpJobStatus.TransferState(70, 200, 35, 100, 3)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_lftp_statuses([running_status])

        release = self.model_builder.build_model().get_file("release")

        self.assertEqual(70, release.transferred_size)
        self.assertEqual(35, release.download_progress)
        self.assertEqual((), self.model_builder.get_trusted_final_leaf_paths("release"))

    def test_split_root_final_directory_staging_file_collision_does_not_trust_descendants(self):
        local_dir = tempfile.mkdtemp(prefix="test_split_root_final_directory_collision")
        self.addCleanup(shutil.rmtree, local_dir)
        staging_dir = os.path.join(local_dir, "incomplete")
        os.mkdir(staging_dir)
        os.mkdir(os.path.join(local_dir, "release"))
        with open(os.path.join(local_dir, "release", "complete.mkv"), "w") as handle:
            handle.write("complete")
        with open(os.path.join(staging_dir, "release"), "w") as handle:
            handle.write("incomplete")

        local_root = LocalScanner(local_dir, use_temp_file=False, staging_path=staging_dir).scan()[0]
        local_complete = list(local_root.iter_children())[0]
        remote_root = SystemFile("release", local_complete.size, True)
        remote_root.add_child(SystemFile(
            "complete.mkv", local_complete.size, False,
            time_modified=local_complete.timestamp_modified, mtime_ns=local_complete.mtime_ns
        ))

        self.assertTrue(local_root.has_staging_collision)
        self.assertEqual(
            0,
            ModelBuilder._ModelBuilder__trusted_final_leaf_bytes(remote_root, local_root),
        )

    def test_split_root_nested_type_collision_does_not_trust_descendant_from_scanner_tree(self):
        local_dir = tempfile.mkdtemp(prefix="test_split_root_nested_collision")
        self.addCleanup(shutil.rmtree, local_dir)
        staging_dir = os.path.join(local_dir, "incomplete")
        os.mkdir(staging_dir)
        os.makedirs(os.path.join(local_dir, "release", "nested"))
        with open(os.path.join(local_dir, "release", "nested", "complete.mkv"), "w") as handle:
            handle.write("complete")
        os.mkdir(os.path.join(staging_dir, "release"))
        with open(os.path.join(staging_dir, "release", "nested"), "w") as handle:
            handle.write("incomplete")
        with open(os.path.join(staging_dir, "release", "partial.mkv"), "w") as handle:
            handle.write("part")

        local_root = LocalScanner(local_dir, use_temp_file=False, staging_path=staging_dir).scan()[0]
        local_children = {child.name: child for child in local_root.iter_children()}
        local_complete = list(local_children["nested"].iter_children())[0]
        local_partial = local_children["partial.mkv"]
        remote_root = SystemFile("release", local_complete.size + 100, True)
        remote_nested = SystemFile("nested", local_complete.size, True)
        remote_nested.add_child(SystemFile(
            "complete.mkv", local_complete.size, False,
            time_modified=local_complete.timestamp_modified, mtime_ns=local_complete.mtime_ns
        ))
        remote_root.add_child(remote_nested)
        remote_root.add_child(SystemFile("partial.mkv", 100, False))
        running_status = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "release", "")
        running_status.total_transfer_state = LftpJobStatus.TransferState(
            local_partial.size, remote_root.size, 50, 100, 3
        )
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_lftp_statuses([running_status])

        release = self.model_builder.build_model().get_file("release")

        self.assertTrue(local_children["nested"].has_staging_collision)
        self.assertEqual(local_partial.size, release.transferred_size)
        self.assertEqual((), self.model_builder.get_trusted_final_leaf_paths("release"))

    def test_build_state_dir_persist_staging_root_stays_default_with_incomplete_remote_children(self):
        remote_root = SystemFile("release", 300, True)
        remote_root.add_child(SystemFile("part1.rar", 100, False))
        remote_root.add_child(SystemFile("part2.rar", 100, False))
        remote_root.add_child(SystemFile("part3.rar", 100, False))

        local_root = SystemFile("release", 500, True, is_staging=True)
        local_root.add_child(SystemFile("part1.rar", 100, False, is_staging=True))
        local_root.add_child(SystemFile("part2.rar", 100, False, is_staging=True))
        local_root.add_child(SystemFile("movie.mkv", 300, False, is_staging=True))

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_downloaded_files({"release"})

        model = self.model_builder.build_model()

        self.assertEqual(ModelFile.State.DEFAULT, model.get_file("release").state)

    def test_build_state_dir_persist_staging_root_downloaded_when_remote_children_are_complete(self):
        remote_root = SystemFile("release", 200, True)
        remote_root.add_child(SystemFile("part1.rar", 100, False))
        remote_root.add_child(SystemFile("part2.rar", 100, False))

        local_root = SystemFile("release", 200, True, is_staging=True)
        local_root.add_child(SystemFile("part1.rar", 100, False, is_staging=True))
        local_root.add_child(SystemFile("part2.rar", 100, False, is_staging=True))

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_downloaded_files({"release"})

        model = self.model_builder.build_model()

        self.assertEqual(ModelFile.State.DOWNLOADED, model.get_file("release").state)

    def test_cold_stage_phase_respects_final_stop_and_terminal_failure(self):
        pair_id = "fixture-pair"
        file_id = ModelFile.build_file_id("fixture-folder", pair_id)
        for case in ("stage", "final", "stopped", "failed", "extracted", "placed"):
            with self.subTest(case=case):
                is_staging = case in ("stage", "stopped", "failed")
                remote = SystemFile("fixture-folder", 10, True, mtime_ns=1_000_000_000)
                local = SystemFile("fixture-folder", 10, True, is_staging=is_staging, mtime_ns=1_000_000_000)
                for tree in (remote, local):
                    tree.path_pair_id = pair_id
                    child = SystemFile("payload.bin", 10, False, is_staging=tree.is_staging, mtime_ns=1_000_000_000)
                    child.path_pair_id = pair_id
                    tree.add_child(child)
                builder = ModelBuilder()
                builder.set_remote_files([remote])
                builder.set_local_files([local])
                if case == "stopped":
                    builder.set_stopped_files({file_id})
                elif case == "failed":
                    builder.set_move_failed_files({file_id})
                elif case == "extracted":
                    builder.set_extracted_files({file_id})
                elif case == "placed":
                    builder.set_final_move_succeeded_files({file_id})

                built = builder.build_model().get_file(file_id)
                self.assertEqual(case == "stage", built.final_move_pending)
                self.assertEqual(case == "stopped", built.explicitly_stopped)
                self.assertEqual(case == "placed", built.final_move_succeeded)
                if case != "stopped":
                    expected = {"failed": ModelFile.State.MOVE_FAILED, "extracted": ModelFile.State.EXTRACTED}
                    self.assertEqual(expected.get(case, ModelFile.State.DOWNLOADED), built.state)

    def test_build_state_dir_recent_snapshot_staging_root_stays_downloading_with_incomplete_remote_children(self):
        remote_root = SystemFile("release", 300, True)
        remote_root.add_child(SystemFile("part1.rar", 100, False))
        remote_root.add_child(SystemFile("part2.rar", 100, False))
        remote_root.add_child(SystemFile("part3.rar", 100, False))

        local_root = SystemFile("release", 500, True, is_staging=True)
        local_root.add_child(SystemFile("part1.rar", 100, False, is_staging=True))
        local_root.add_child(SystemFile("part2.rar", 100, False, is_staging=True))
        local_root.add_child(SystemFile("movie.mkv", 300, False, is_staging=True))

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots["release"] = \
            _RecentLiveTransferSnapshot(
                root_file_id="release",
                size_local=290,
                percent_local=97,
                speed=1000,
                eta=1
            )

        model = self.model_builder.build_model()
        built_root = model.get_file("release")

        self.assertEqual(ModelFile.State.DOWNLOADING, built_root.state)
        self.assertEqual(290, built_root.transferred_size)
        self.assertEqual(97, built_root.download_progress)

    def test_build_state_dir_recent_snapshot_staging_root_downloaded_when_remote_children_are_complete(self):
        remote_root = SystemFile("release", 200, True)
        remote_root.add_child(SystemFile("part1.rar", 100, False))
        remote_root.add_child(SystemFile("part2.rar", 100, False))

        local_root = SystemFile("release", 200, True, is_staging=True)
        local_root.add_child(SystemFile("part1.rar", 100, False, is_staging=True))
        local_root.add_child(SystemFile("part2.rar", 100, False, is_staging=True))

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots["release"] = \
            _RecentLiveTransferSnapshot(
                root_file_id="release",
                size_local=190,
                percent_local=95,
                speed=1000,
                eta=1
            )

        model = self.model_builder.build_model()
        built_root = model.get_file("release")

        self.assertEqual(ModelFile.State.DOWNLOADED, built_root.state)
        self.assertEqual(200, built_root.transferred_size)
        self.assertEqual(100, built_root.download_progress)
        self.assertNotIn("release", self.model_builder._ModelBuilder__recent_live_transfer_snapshots)

    def test_build_state_dir_staging_root_downloaded_when_remote_child_size_is_unknown(self):
        remote_root = SystemFile("release", 100, True)
        remote_child = SystemFile("part1.rar", 0, False)
        remote_child._SystemFile__size = None
        remote_root.add_child(remote_child)

        local_root = SystemFile("release", 100, True, is_staging=True)

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

        model = self.model_builder.build_model()

        self.assertEqual(ModelFile.State.DOWNLOADED, model.get_file("release").state)

    @staticmethod
    def __build_deep_wide_tree(name: str, depth: int, breadth: int, leaf_size):
        """Build a balanced tree for traversal-shaped model-builder coverage."""
        if depth == 0:
            size = leaf_size(name) if callable(leaf_size) else leaf_size
            return SystemFile(name, size, False)
        children = [
            TestModelBuilder.__build_deep_wide_tree(f"{name}.{i}", depth - 1, breadth, leaf_size)
            for i in range(breadth)
        ]
        sized = SystemFile(name, sum(c.size for c in children), True)
        for child in children:
            sized.add_child(child)
        return sized

    def test_build_state_deep_wide_tree_downloaded(self):
        remote = TestModelBuilder.__build_deep_wide_tree("a", depth=4, breadth=4, leaf_size=10)
        local = TestModelBuilder.__build_deep_wide_tree("a", depth=4, breadth=4, leaf_size=10)

        self.model_builder.set_remote_files([remote])
        self.model_builder.set_local_files([local])

        model = self.model_builder.build_model()

        self.assertEqual(ModelFile.State.DOWNLOADED, model.get_file("a").state)

    def test_build_state_deep_wide_tree_incomplete_leaf(self):
        remote = TestModelBuilder.__build_deep_wide_tree("a", depth=4, breadth=4, leaf_size=10)
        incomplete_leaf = "a.3.3.3.3"

        def local_leaf_size(leaf_name: str) -> int:
            return 1 if leaf_name == incomplete_leaf else 10

        local = TestModelBuilder.__build_deep_wide_tree(
            "a",
            depth=4,
            breadth=4,
            leaf_size=local_leaf_size,
        )

        self.model_builder.set_remote_files([remote])
        self.model_builder.set_local_files([local])

        model = self.model_builder.build_model()

        self.assertEqual(ModelFile.State.DEFAULT, model.get_file("a").state)

    def test_build_state_keeps_final_root_remote_size_match_completed(self):
        self.model_builder.set_remote_files([SystemFile("archive.zip", 100, False)])
        self.model_builder.set_local_files([SystemFile("archive.zip", 100, False)])
        self.model_builder.set_extracted_files({"archive.zip"})

        model = self.model_builder.build_model()

        self.assertEqual(ModelFile.State.EXTRACTED, model.get_file("archive.zip").state)

    def test_build_remote_size(self):
        self.model_builder.set_remote_files([SystemFile("a", 42, False)])
        model = self.model_builder.build_model()
        self.assertEqual(42, model.get_file("a").remote_size)

        self.model_builder.clear()
        self.model_builder.set_local_files([SystemFile("a", 42, False)])
        model = self.model_builder.build_model()
        self.assertEqual(None, model.get_file("a").remote_size)

        self.model_builder.clear()
        self.model_builder.set_lftp_statuses([
            LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "a", "")
        ])
        model = self.model_builder.build_model()
        self.assertEqual(None, model.get_file("a").remote_size)

    def test_build_remote_size_from_status_is_ignored(self):
        self.model_builder.set_remote_files([SystemFile("a", 42, False)])
        s = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        s.total_transfer_state = LftpJobStatus.TransferState(None, 12345, None, None, None)
        self.model_builder.set_lftp_statuses([s])
        model = self.model_builder.build_model()
        self.assertEqual(42, model.get_file("a").remote_size)

    def test_build_local_size(self):
        self.model_builder.set_local_files([SystemFile("a", 42, False)])
        model = self.model_builder.build_model()
        self.assertEqual(42, model.get_file("a").local_size)

        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 42, False)])
        model = self.model_builder.build_model()
        self.assertEqual(None, model.get_file("a").local_size)

        self.model_builder.clear()
        self.model_builder.set_lftp_statuses([
            LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "a", "")
        ])
        model = self.model_builder.build_model()
        self.assertEqual(None, model.get_file("a").local_size)

    def test_build_local_size_from_status_is_ignored(self):
        self.model_builder.set_local_files([SystemFile("a", 42, False)])
        s = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        s.total_transfer_state = LftpJobStatus.TransferState(12345, 1000, 0.25, None, None)
        self.model_builder.set_lftp_statuses([s])
        model = self.model_builder.build_model()
        self.assertEqual(42, model.get_file("a").local_size)

    def test_build_local_size_downloading(self):
        self.model_builder.set_local_files([SystemFile("a", 42, False)])
        self.model_builder.set_active_files([SystemFile("a", 99, False)])
        s = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        s.total_transfer_state = LftpJobStatus.TransferState(12345, 1000, 0.25, None, None)
        self.model_builder.set_lftp_statuses([s])
        model = self.model_builder.build_model()
        self.assertEqual(99, model.get_file("a").local_size)

    def test_build_download_progress(self):
        remote_root = SystemFile("a", 100, True)
        remote_child = SystemFile("aa", 100, False)
        remote_root.add_child(remote_child)

        local_root = SystemFile("a", 24, True)
        local_child = SystemFile("aa", 24, False)
        local_root.add_child(local_child)

        s = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "a", "")
        s.total_transfer_state = LftpJobStatus.TransferState(24, 100, 60, 1000, 5)
        s.add_active_file_transfer_state("aa", LftpJobStatus.TransferState(24, 100, 60, 500, 3))

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_lftp_statuses([s])
        model = self.model_builder.build_model()
        m_a = model.get_file("a")
        m_a_ch = {m.name: m for m in m_a.get_children()}

        self.assertEqual(24, m_a.local_size)
        self.assertEqual(100, m_a.remote_size)
        self.assertEqual(60, m_a.download_progress)
        self.assertEqual(60, m_a_ch["aa"].download_progress)

    def test_nested_canonical_pget_status_updates_owning_child_without_orphan_root(self):
        path_pair_id = "pair-a"
        remote_root = SystemFile("release", 100, True)
        remote_nested = SystemFile("nested", 100, True)
        remote_nested.add_child(SystemFile("episode.bin", 100, False))
        remote_root.add_child(remote_nested)
        remote_root.path_pair_id = path_pair_id
        local_root = SystemFile("release", 40, True, is_staging=True)
        local_nested = SystemFile("nested", 40, True, is_staging=True)
        local_nested.add_child(SystemFile("episode.bin", 40, False, is_staging=True))
        local_root.add_child(local_nested)
        local_root.path_pair_id = path_pair_id
        status = LftpJobStatus(
            3, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING,
            "release/nested/episode.bin", "",
        )
        status.path_pair_id = path_pair_id
        status.total_transfer_state = LftpJobStatus.TransferState(40, 100, 40, 500, 3)

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_lftp_statuses([status])

        model = self.model_builder.build_model()
        root_file_id = ModelFile.build_file_id("release", path_pair_id)
        self.assertEqual({root_file_id}, model.get_file_ids())
        release = model.get_file(root_file_id)
        nested = {child.name: child for child in release.get_children()}["nested"]
        episode = nested.get_children()[0]
        self.assertEqual(ModelFile.State.DOWNLOADING, episode.state)
        self.assertEqual(40, episode.transferred_size)
        self.assertEqual(40, episode.download_progress)
        self.assertEqual(500, episode.downloading_speed)
        self.assertEqual(3, episode.eta)

    def test_nested_canonical_queued_status_updates_owning_child_without_orphan_root(self):
        path_pair_id = "pair-a"
        for status_type in (LftpJobStatus.Type.PGET, LftpJobStatus.Type.GET):
            with self.subTest(status_type=status_type):
                remote_root = SystemFile("release", 100, True)
                remote_nested = SystemFile("nested", 100, True)
                remote_nested.add_child(SystemFile("episode.bin", 100, False))
                remote_root.add_child(remote_nested)
                remote_root.path_pair_id = path_pair_id
                status = LftpJobStatus(
                    3, status_type, LftpJobStatus.State.QUEUED,
                    "release/nested/episode.bin", "",
                )
                status.path_pair_id = path_pair_id

                self.model_builder.clear()
                self.model_builder.set_remote_files([remote_root])
                self.model_builder.set_lftp_statuses([status])

                model = self.model_builder.build_model()
                root_file_id = ModelFile.build_file_id("release", path_pair_id)
                self.assertEqual({root_file_id}, model.get_file_ids())
                episode = next(child for child in next(
                    child for child in model.get_file(root_file_id).get_children() if child.name == "nested"
                ).get_children() if child.name == "episode.bin")
                self.assertEqual(ModelFile.State.QUEUED, episode.state)
                self.assertTrue(episode.is_stoppable)

    def test_recovery_pget_status_projects_onto_nested_child_without_orphan_root(self):
        path_pair_id = "pair-a"
        remote_root = SystemFile("release", 100, True)
        remote_root.add_child(SystemFile("unsafe-sibling.bin", 100, False))
        remote_root.path_pair_id = path_pair_id
        # LFTP parses a running recovery PGET as a basename and records the
        # staging output path.  Its unique remote pair maps that exact leaf
        # back to the canonical relative identity before ModelBuilder sees it.
        status = LftpJobStatus(
            3, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING,
            "unsafe-sibling.bin", "",
            remote_path="/remote/a/release/unsafe-sibling.bin",
            local_path="/staging/a/release/unsafe-sibling.bin",
        )
        status.total_transfer_state = LftpJobStatus.TransferState(40, 100, 40, 500, 3)
        lftp = Lftp.__new__(Lftp)
        lftp._Lftp__path_pairs_by_id = {
            path_pair_id: {"name": "Pair A", "remote_path": "/remote/a", "local_path": "/library/a"},
        }
        lftp._Lftp__annotate_status_path_pairs([status])

        self.assertEqual(ModelFile.build_file_id("release/unsafe-sibling.bin", path_pair_id), status.file_id)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_lftp_statuses([status])

        model = self.model_builder.build_model()
        root_file_id = ModelFile.build_file_id("release", path_pair_id)
        self.assertEqual({root_file_id}, model.get_file_ids())
        child = model.get_file(root_file_id).get_children()[0]
        self.assertEqual("unsafe-sibling.bin", child.name)
        self.assertEqual(ModelFile.State.DOWNLOADING, child.state)
        self.assertEqual(40, child.download_progress)

    def test_recovery_active_leaf_and_pget_status_project_onto_remote_child_without_orphan_root(self):
        path_pair_id = "pair-a"
        remote_root = SystemFile("release", 100, True)
        remote_root.add_child(SystemFile("unsafe-sibling.bin", 100, False))
        remote_root.path_pair_id = path_pair_id
        # ActiveScanner reports the recovered staging leaf as its canonical
        # relative path rather than as a directory tree.
        active_leaf = SystemFile("release/unsafe-sibling.bin", 2, False)
        active_leaf.path_pair_id = path_pair_id
        status = LftpJobStatus(
            3, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING,
            "release/unsafe-sibling.bin", "",
        )
        status.path_pair_id = path_pair_id
        status.total_transfer_state = LftpJobStatus.TransferState(2, 100, 2, 3072, 3)

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_active_files([active_leaf])
        self.model_builder.set_lftp_statuses([status])

        model = self.model_builder.build_model()
        root_file_id = ModelFile.build_file_id("release", path_pair_id)
        self.assertEqual({root_file_id}, model.get_file_ids())
        child = model.get_file(root_file_id).get_children()[0]
        self.assertEqual("unsafe-sibling.bin", child.name)
        self.assertTrue(child.remote_present)
        self.assertTrue(child.local_present)
        self.assertEqual(ModelFile.State.DOWNLOADING, child.state)
        self.assertEqual(2, child.download_progress)
        self.assertEqual(3072, child.downloading_speed)

    def test_unmatched_canonical_active_leaf_remains_a_separate_root(self):
        path_pair_id = "pair-a"
        remote_root = SystemFile("release", 100, True)
        remote_root.add_child(SystemFile("remote.bin", 100, False))
        remote_root.path_pair_id = path_pair_id
        active_leaf = SystemFile("release/unsafe-sibling.bin", 2, False)
        active_leaf.path_pair_id = path_pair_id

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_active_files([active_leaf])

        model = self.model_builder.build_model()
        self.assertEqual({
            ModelFile.build_file_id("release", path_pair_id),
            ModelFile.build_file_id("release/unsafe-sibling.bin", path_pair_id),
        }, model.get_file_ids())

    def test_nested_canonical_get_fallback_updates_child_without_orphan_root(self):
        path_pair_id = "pair-a"
        remote_root = SystemFile("release", 100, True)
        remote_nested = SystemFile("nested", 100, True)
        remote_nested.add_child(SystemFile("episode.bin", 100, False))
        remote_root.add_child(remote_nested)
        remote_root.path_pair_id = path_pair_id
        local_root = SystemFile("release", 40, True, is_staging=True)
        local_nested = SystemFile("nested", 40, True, is_staging=True)
        local_nested.add_child(SystemFile("episode.bin", 40, False, is_staging=True))
        local_root.add_child(local_nested)
        local_root.path_pair_id = path_pair_id
        # A malformed PGET sidecar is parsed as the safe single-stream GET
        # fallback while retaining its canonical nested identity.
        status = LftpJobStatus(
            3, LftpJobStatus.Type.GET, LftpJobStatus.State.RUNNING,
            "release/nested/episode.bin", "",
        )
        status.path_pair_id = path_pair_id
        status.total_transfer_state = LftpJobStatus.TransferState(40, 100, 40, 500, 3)

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_lftp_statuses([status])

        model = self.model_builder.build_model()
        root_file_id = ModelFile.build_file_id("release", path_pair_id)
        self.assertEqual({root_file_id}, model.get_file_ids())
        episode = next(child for child in next(
            child for child in model.get_file(root_file_id).get_children() if child.name == "nested"
        ).get_children() if child.name == "episode.bin")
        self.assertEqual(ModelFile.State.DOWNLOADING, episode.state)
        self.assertEqual(40, episode.download_progress)

    def test_build_download_progress_fractional_percent_local(self):
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 100, False)])
        self.model_builder.set_local_files([SystemFile("a", 25, False)])
        s = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        s.total_transfer_state = LftpJobStatus.TransferState(25, 100, 0.25, 1000, 5)
        self.model_builder.set_lftp_statuses([s])
        model = self.model_builder.build_model()
        self.assertEqual(25, model.get_file("a").download_progress)

    def test_build_download_progress_percent_local_one_is_literal_percent(self):
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 100, False)])
        self.model_builder.set_local_files([SystemFile("a", 1, False)])
        s = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        s.total_transfer_state = LftpJobStatus.TransferState(1, 100, 1.0, 1000, 5)
        self.model_builder.set_lftp_statuses([s])
        model = self.model_builder.build_model()
        self.assertEqual(1, model.get_file("a").download_progress)

    def test_build_with_empty_recent_transfer_store_skips_scoped_snapshot_resolution(self):
        remote = SystemFile("folder", 200, True)
        remote.path_pair_id = "pair-a"
        remote.add_child(SystemFile("leaf.bin", 200, False))
        local = SystemFile("folder", 100, True)
        local.path_pair_id = "pair-a"
        local.add_child(SystemFile("leaf.bin", 100, False))
        self.model_builder.set_remote_files([remote])
        self.model_builder.set_local_files([local])

        with patch.object(
                self.model_builder,
                "_ModelBuilder__resolve_recent_live_transfer_snapshot",
                wraps=self.model_builder._ModelBuilder__resolve_recent_live_transfer_snapshot,
        ) as resolve:
            model = self.model_builder.build_model()

        root = model.get_file(ModelFile.build_file_id("folder", "pair-a"))
        self.assertEqual(ModelFile.State.DEFAULT, root.state)
        self.assertEqual(100, root.get_children()[0].local_size)
        resolve.assert_not_called()

    def test_build_recent_live_transfer_snapshot_handoff(self):
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 1000, False)])
        self.model_builder.set_local_files([SystemFile("a", 950, False)])
        status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        status.total_transfer_state = LftpJobStatus.TransferState(975, 1000, 97, 1000, 5)
        self.model_builder.set_lftp_statuses([status])

        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DOWNLOADING, file_a.state)
        self.assertEqual(975, file_a.transferred_size)
        self.assertEqual(97, file_a.download_progress)
        self.assertFalse(self.model_builder.has_changes())

        self.model_builder.set_lftp_statuses([])
        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DOWNLOADING, file_a.state)
        self.assertEqual(975, file_a.transferred_size)
        self.assertEqual(97, file_a.download_progress)
        self.assertFalse(self.model_builder.has_changes())

        self.model_builder.set_local_files([SystemFile("a", 975, False)])
        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DEFAULT, file_a.state)
        self.assertEqual(975, file_a.transferred_size)
        self.assertIsNone(file_a.download_progress)
        self.assertFalse(self.model_builder.has_changes())

        self.model_builder.set_local_files([SystemFile("a", 1000, False)])
        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DOWNLOADED, file_a.state)
        self.assertEqual(1000, file_a.transferred_size)
        self.assertEqual(100, file_a.download_progress)
        self.assertFalse(self.model_builder.has_changes())

    def test_running_null_counter_handoff_preserves_live_floor_until_terminal_scan(self):
        file_name = "sample.bin"
        remote_size = 33_554_432
        prior_bytes = 33_506_687
        self.model_builder.set_remote_files([SystemFile(file_name, remote_size, False)])
        # The live LFTP counter and local scan can agree on bytes while the
        # status row still has no usable counters.
        self.model_builder.set_local_files([SystemFile(file_name, prior_bytes, False)])

        running = LftpJobStatus(
            7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "",
        )
        running.total_transfer_state = LftpJobStatus.TransferState(
            prior_bytes, remote_size, 99, 1_000_000, 1,
        )
        self.model_builder.set_lftp_statuses([running])

        initial = self.model_builder.build_model().get_file(file_name)
        self.assertEqual(ModelFile.State.DOWNLOADING, initial.state)
        self.assertEqual(prior_bytes, initial.transferred_size)
        self.assertEqual(99, initial.download_progress)

        # The same target/job can briefly have a status row without usable
        # counters while the local completion scan is still pending.
        null_counter_status = LftpJobStatus(
            running.id, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "",
        )
        null_counter_status.total_transfer_state = LftpJobStatus.TransferState(
            None, None, None, None, None,
        )
        self.model_builder.set_lftp_statuses([null_counter_status])

        handoff = self.model_builder.build_model().get_file(file_name)
        self.assertEqual(ModelFile.State.DOWNLOADING, handoff.state)
        self.assertEqual(prior_bytes, handoff.transferred_size)
        self.assertEqual(99, handoff.download_progress)

        replacement_status = LftpJobStatus(
            8, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "",
        )
        replacement_status.total_transfer_state = LftpJobStatus.TransferState(
            None, None, None, None, None,
        )
        self.model_builder.set_lftp_statuses([replacement_status])

        replacement = self.model_builder.build_model().get_file(file_name)
        self.assertEqual(ModelFile.State.DOWNLOADING, replacement.state)
        self.assertEqual(prior_bytes, replacement.transferred_size)
        self.assertIsNone(replacement.download_progress)

        self.model_builder.set_local_files([SystemFile(file_name, remote_size, False)])
        self.model_builder.set_lftp_statuses([])
        terminal = self.model_builder.build_model().get_file(file_name)
        self.assertEqual(ModelFile.State.DOWNLOADED, terminal.state)
        self.assertEqual(remote_size, terminal.transferred_size)
        self.assertEqual(100, terminal.download_progress)

    def test_running_same_job_lower_checkpoint_without_remote_denominator_keeps_floor(self):
        file_name = "same-job-lower-checkpoint.bin"
        remote = SystemFile(file_name, 100, False)
        previous = _RecentLiveTransferSnapshot(
            root_file_id=file_name,
            size_local=99,
            percent_local=99,
            speed=10,
            eta=1,
            lftp_job_id=7,
            lftp_job_type=LftpJobStatus.Type.PGET.value,
        )

        lower = ModelBuilder._ModelBuilder__combine_split_root_transfer_state(
            _TransferState(92, None, 92, 8, 2),
            remote,
            None,
            previous,
            7,
            LftpJobStatus.Type.PGET,
        )
        recovered = ModelBuilder._ModelBuilder__combine_split_root_transfer_state(
            _TransferState(99, None, 99, 12, 0),
            remote,
            None,
            previous,
            7,
            LftpJobStatus.Type.PGET,
        )
        replacement = ModelBuilder._ModelBuilder__combine_split_root_transfer_state(
            _TransferState(92, None, 92, 8, 2),
            remote,
            None,
            previous,
            8,
            LftpJobStatus.Type.PGET,
        )

        self.assertEqual((99, 99), (lower.size_local, lower.percent_local))
        self.assertEqual((99, 99), (recovered.size_local, recovered.percent_local))
        self.assertEqual((92, 92), (replacement.size_local, replacement.percent_local))

    def test_counterless_same_id_type_change_evicts_recent_snapshot(self):
        file_name = "type-change.bin"
        self.model_builder.set_remote_files([SystemFile(file_name, 100, False)])
        self.model_builder.set_local_files([SystemFile(file_name, 40, False)])
        running_get = LftpJobStatus(
            4, LftpJobStatus.Type.GET, LftpJobStatus.State.RUNNING, file_name, "",
        )
        running_get.total_transfer_state = LftpJobStatus.TransferState(40, 100, 40, 10, 2)
        self.model_builder.set_lftp_statuses([running_get])
        self.model_builder.build_model()
        self.assertIn(file_name, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)

        counterless_pget = LftpJobStatus(
            4, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "",
        )
        counterless_pget.total_transfer_state = LftpJobStatus.TransferState(
            None, None, None, None, None,
        )
        self.model_builder.set_lftp_statuses([counterless_pget])
        changed_type = self.model_builder.build_model().get_file(file_name)

        self.assertEqual(ModelFile.State.DOWNLOADING, changed_type.state)
        self.assertEqual(40, changed_type.transferred_size)
        self.assertIsNone(changed_type.download_progress)
        self.assertNotIn(file_name, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)

    def test_stopped_resume_same_id_type_change_evicts_retained_snapshot(self):
        file_name = "stopped-type-change.bin"
        self.model_builder.set_remote_files([SystemFile(file_name, 1000, False)])
        self.model_builder.set_local_files([SystemFile(file_name, 650, False)])
        running_pget = LftpJobStatus(
            6, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "",
        )
        running_pget.total_transfer_state = LftpJobStatus.TransferState(750, 1000, 75, 10, 2)
        self.model_builder.set_lftp_statuses([running_pget])
        self.model_builder.build_model()

        self.model_builder.set_stopped_files({file_name})
        self.model_builder.set_lftp_statuses([])
        self.model_builder.build_model()
        self.assertIn(file_name, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)

        resumed_get = LftpJobStatus(
            6, LftpJobStatus.Type.GET, LftpJobStatus.State.RUNNING, file_name, "",
        )
        resumed_get.total_transfer_state = LftpJobStatus.TransferState(700, 1000, 70, 10, 2)
        self.model_builder.set_stopped_files(set())
        self.model_builder.set_lftp_statuses([resumed_get])
        resumed = self.model_builder.build_model().get_file(file_name)

        self.assertEqual(ModelFile.State.DOWNLOADING, resumed.state)
        self.assertEqual(700, resumed.transferred_size)
        self.assertEqual(70, resumed.download_progress)
        self.assertNotIn(file_name, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)

    def test_build_recent_live_transfer_snapshot_rekeys_legacy_alias_to_canonical_file_id(self):
        self.model_builder.clear()
        qualified_file_id = ModelFile.build_file_id("dup", "movies")
        remote_file = SystemFile("dup", 1000, False)
        remote_file.path_pair_id = "movies"
        local_file = SystemFile("dup", 900, False)
        local_file.path_pair_id = "movies"
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots["dup"] = _RecentLiveTransferSnapshot(
            root_file_id="dup",
            size_local=950,
            percent_local=95,
            speed=1000,
            eta=5
        )

        model = self.model_builder.build_model()
        built_file = model.get_file(qualified_file_id)

        self.assertEqual(ModelFile.State.DOWNLOADING, built_file.state)
        self.assertEqual(950, built_file.transferred_size)
        self.assertEqual(95, built_file.download_progress)
        self.assertIn(qualified_file_id, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)
        self.assertNotIn("dup", self.model_builder._ModelBuilder__recent_live_transfer_snapshots)

    def test_build_recent_live_transfer_child_snapshot_handoff_uses_real_file_id(self):
        remote_root = SystemFile("a", 1000, True)
        remote_child = SystemFile("aa", 1000, False)
        remote_root.add_child(remote_child)

        local_root = SystemFile("a", 650, True)
        local_child = SystemFile("aa", 650, False)
        local_root.add_child(local_child)

        running_status = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "a", "")
        running_status.total_transfer_state = LftpJobStatus.TransferState(750, 1000, 75, 1000, 5)
        running_status.add_active_file_transfer_state("aa", LftpJobStatus.TransferState(750, 1000, 75, 1000, 5))

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_lftp_statuses([running_status])

        model = self.model_builder.build_model()
        built_child = model.get_file("a").get_children()[0]
        self.assertEqual(ModelFile.build_file_id(os.path.join("a", "aa"), None), built_child.file_id)
        self.assertEqual(ModelFile.State.DOWNLOADING, built_child.state)
        self.assertEqual(750, built_child.transferred_size)
        self.assertEqual(75, built_child.download_progress)
        self.assertFalse(self.model_builder.has_changes())

        self.model_builder.set_lftp_statuses([])
        model = self.model_builder.build_model()
        built_child = model.get_file("a").get_children()[0]
        self.assertEqual(ModelFile.build_file_id(os.path.join("a", "aa"), None), built_child.file_id)
        self.assertEqual(ModelFile.State.DOWNLOADING, built_child.state)
        self.assertEqual(750, built_child.transferred_size)
        self.assertEqual(75, built_child.download_progress)
        self.assertFalse(self.model_builder.has_changes())

        caught_up_local_root = SystemFile("a", 750, True)
        caught_up_local_child = SystemFile("aa", 750, False)
        caught_up_local_root.add_child(caught_up_local_child)
        self.model_builder.set_local_files([caught_up_local_root])
        model = self.model_builder.build_model()
        built_child = model.get_file("a").get_children()[0]
        self.assertEqual(ModelFile.State.DEFAULT, built_child.state)
        self.assertEqual(750, built_child.transferred_size)
        self.assertIsNone(built_child.download_progress)
        self.assertFalse(self.model_builder.has_changes())

    def test_idle_child_render_derives_snapshot_aliases_once_for_an_unrelated_live_root(self):
        builder = self.model_builder
        selected, peer = "pair-a", "pair-b"
        remote = SystemFile("wide", 20, True)
        remote.path_pair_id = selected
        for index in range(20):
            remote.add_child(SystemFile(f"part-{index}.bin", 1))
        builder.set_remote_files([remote])
        peer_id = ModelFile.build_file_id(remote.name, peer)
        builder._ModelBuilder__recent_live_transfer_snapshots[peer_id] = _RecentLiveTransferSnapshot(
            root_file_id=peer_id, size_local=10, percent_local=50, speed=1, eta=10,
        )
        selected_id = ModelFile.build_file_id(remote.name, selected)
        derive_aliases = ModelBuilder._ModelBuilder__candidate_snapshot_root_aliases

        with patch.object(ModelBuilder, "_ModelBuilder__candidate_snapshot_root_aliases", wraps=derive_aliases) as aliases:
            root = builder.build_model().get_file(selected_id)

        selected_resolutions = [call for call in aliases.call_args_list if call.args == (selected_id,)]
        self.assertEqual(root.child_count, 20)
        self.assertIn(len(selected_resolutions), (1, 2))
        self.assertTrue(all(child.transferred_size in (None, 0) for child in root.iter_children()))

    def test_build_recent_live_transfer_snapshot_without_size_local_is_not_retained(self):
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 1000, False)])
        self.model_builder.set_local_files([SystemFile("a", 650, False)])

        status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        status.total_transfer_state = LftpJobStatus.TransferState(None, 1000, 75, 1000, 5)
        self.model_builder.set_lftp_statuses([status])

        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DOWNLOADING, file_a.state)
        self.assertEqual(650, file_a.transferred_size)
        self.assertEqual(75, file_a.download_progress)

        self.model_builder.set_lftp_statuses([])
        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DEFAULT, file_a.state)
        self.assertEqual(650, file_a.transferred_size)
        self.assertIsNone(file_a.download_progress)
        self.assertFalse(self.model_builder.has_changes())

    def test_build_recent_live_transfer_snapshot_is_evicted_when_file_disappears(self):
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 1000, False)])
        self.model_builder.set_local_files([SystemFile("a", 700, False)])

        status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        status.total_transfer_state = LftpJobStatus.TransferState(750, 1000, 75, 1000, 5)
        self.model_builder.set_lftp_statuses([status])

        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DOWNLOADING, model.get_file("a").state)

        self.model_builder.set_lftp_statuses([])
        self.model_builder.set_remote_files([])
        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DEFAULT, file_a.state)
        self.assertFalse(self.model_builder.has_changes())

        self.model_builder.set_remote_files([SystemFile("a", 1000, False)])
        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DEFAULT, file_a.state)
        self.assertFalse(self.model_builder.has_changes())

    def test_build_recent_live_transfer_snapshot_is_not_applied_to_queued_state(self):
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 1000, False)])
        self.model_builder.set_local_files([SystemFile("a", 650, False)])

        running_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        running_status.total_transfer_state = LftpJobStatus.TransferState(750, 1000, 75, 1000, 5)
        self.model_builder.set_lftp_statuses([running_status])

        model = self.model_builder.build_model()
        self.assertEqual(750, model.get_file("a").transferred_size)

        queued_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "a", "")
        self.model_builder.set_lftp_statuses([queued_status])

        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.QUEUED, file_a.state)
        self.assertEqual(650, file_a.transferred_size)
        self.assertIsNone(file_a.download_progress)
        self.assertIsNone(file_a.downloading_speed)
        self.assertIsNone(file_a.eta)
        self.assertFalse(self.model_builder.has_changes())

        self.model_builder.set_lftp_statuses([])
        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DEFAULT, file_a.state)
        self.assertEqual(650, file_a.transferred_size)
        self.assertIsNone(file_a.download_progress)
        self.assertIsNone(file_a.downloading_speed)
        self.assertIsNone(file_a.eta)
        self.assertFalse(self.model_builder.has_changes())

    def test_build_stopped_file_name_entry_preserves_retained_transfer_metrics_without_active_state(self):
        self.model_builder.clear()
        remote_file = SystemFile("dup", 1000, False)
        remote_file.path_pair_id = "movies"
        remote_file.path_pair_name = "Movies"
        local_file = SystemFile("dup", 650, False)
        local_file.path_pair_id = "movies"
        local_file.path_pair_name = "Movies"
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        self.model_builder.set_stopped_files({"dup"})

        status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "dup", "")
        status.path_pair_id = "movies"
        status.path_pair_name = "Movies"
        status.total_transfer_state = LftpJobStatus.TransferState(750, 1000, 75, 1000, 5)
        self.model_builder.set_lftp_statuses([status])

        model = self.model_builder.build_model()
        file_dup = model.get_file(ModelFile.build_file_id("dup", "movies"))
        self.assertEqual(ModelFile.State.DEFAULT, file_dup.state)
        self.assertEqual(750, file_dup.transferred_size)
        self.assertEqual(75, file_dup.download_progress)
        self.assertIsNone(file_dup.downloading_speed)
        self.assertIsNone(file_dup.eta)
        self.assertFalse(self.model_builder.has_changes())

    def test_build_status_only_stopped_file_name_entry_preserves_retained_transfer_metrics(self):
        self.model_builder.clear()
        self.model_builder.set_stopped_files({"dup"})

        status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "dup", "")
        status.path_pair_id = "movies"
        status.path_pair_name = "Movies"
        status.total_transfer_state = LftpJobStatus.TransferState(750, 1000, 75, 1000, 5)
        self.model_builder.set_lftp_statuses([status])

        model = self.model_builder.build_model()
        file_dup = model.get_file(ModelFile.build_file_id("dup", "movies"))
        self.assertEqual(ModelFile.State.DEFAULT, file_dup.state)
        self.assertEqual(750, file_dup.transferred_size)
        self.assertEqual(75, file_dup.download_progress)
        self.assertIsNone(file_dup.downloading_speed)
        self.assertIsNone(file_dup.eta)
        self.assertFalse(self.model_builder.has_changes())

    def test_build_stopped_file_id_entry_preserves_retained_snapshot_with_legacy_status_root_id(self):
        self.model_builder.clear()
        remote_file = SystemFile("dup", 1000, False)
        remote_file.path_pair_id = "movies"
        remote_file.path_pair_name = "Movies"
        local_file = SystemFile("dup", 650, False)
        local_file.path_pair_id = "movies"
        local_file.path_pair_name = "Movies"
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        file_id = ModelFile.build_file_id("dup", "movies")
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[file_id] = _RecentLiveTransferSnapshot(
            root_file_id="dup",
            size_local=750,
            percent_local=75,
            speed=1000,
            eta=5
        )
        self.model_builder.set_stopped_files({ModelFile.build_file_id("dup", "movies")})

        model = self.model_builder.build_model()
        file_dup = model.get_file(file_id)
        self.assertEqual(ModelFile.State.DEFAULT, file_dup.state)
        self.assertEqual(750, file_dup.transferred_size)
        self.assertEqual(75, file_dup.download_progress)
        self.assertIsNone(file_dup.downloading_speed)
        self.assertIsNone(file_dup.eta)
        self.assertFalse(self.model_builder.has_changes())

    def test_build_stopped_file_id_entry_does_not_suppress_other_path_pair_snapshot(self):
        self.model_builder.clear()
        remote_file = SystemFile("dup", 1000, False)
        remote_file.path_pair_id = "tv"
        remote_file.path_pair_name = "TV"
        local_file = SystemFile("dup", 650, False)
        local_file.path_pair_id = "tv"
        local_file.path_pair_name = "TV"
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        file_id = ModelFile.build_file_id("dup", "tv")
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[file_id] = _RecentLiveTransferSnapshot(
            root_file_id="dup",
            size_local=750,
            percent_local=75,
            speed=1000,
            eta=5
        )
        self.model_builder.set_stopped_files({ModelFile.build_file_id("dup", "movies")})

        model = self.model_builder.build_model()
        file_dup = model.get_file(file_id)
        self.assertEqual(ModelFile.State.DOWNLOADING, file_dup.state)
        self.assertEqual(750, file_dup.transferred_size)
        self.assertEqual(75, file_dup.download_progress)
        self.assertEqual(1000, file_dup.downloading_speed)
        self.assertEqual(5, file_dup.eta)
        self.assertFalse(self.model_builder.has_changes())

    def test_build_stopped_staging_file_preserves_retained_snapshot_when_local_size_looks_complete(self):
        self.model_builder.clear()
        remote_file = SystemFile("a", 1000, False)
        local_file = SystemFile("a", 1000, False, is_staging=True)
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots["a"] = _RecentLiveTransferSnapshot(
            root_file_id="a",
            size_local=650,
            percent_local=65,
            speed=1000,
            eta=5
        )
        self.model_builder.set_stopped_files({"a"})

        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DEFAULT, file_a.state)
        self.assertEqual(650, file_a.transferred_size)
        self.assertEqual(65, file_a.download_progress)
        self.assertIsNone(file_a.downloading_speed)
        self.assertIsNone(file_a.eta)
        self.assertFalse(self.model_builder.has_changes())

    def test_build_exact_staging_file_publishes_authoritative_completion_bytes(self):
        """Supersedes the old no-fallback expectation for proven completion only."""
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 1000, False)])
        self.model_builder.set_local_files([SystemFile("a", 1000, False, is_staging=True)])

        model = self.model_builder.build_model()

        staged_file = model.get_file("a")
        self.assertEqual(ModelFile.State.DOWNLOADED, staged_file.state)
        self.assertEqual(1000, staged_file.transferred_size)
        self.assertEqual(100, staged_file.download_progress)

    def test_build_partial_staging_file_does_not_use_local_size_as_transferred_fallback(self):
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 1000, False)])
        self.model_builder.set_local_files([SystemFile("a", 999, False, is_staging=True)])

        model = self.model_builder.build_model()

        partial_file = model.get_file("a")
        self.assertEqual(ModelFile.State.DEFAULT, partial_file.state)
        self.assertIsNone(partial_file.transferred_size)
        self.assertIsNone(partial_file.download_progress)

    def test_verified_complete_staging_identity_uses_portable_mtime_without_extras_or_collisions(self):
        remote_mtime_ns = 1_700_000_000_000_000_000
        remote_root = SystemFile("release", 10, True)
        remote_root.add_child(SystemFile("episode.mkv", 10, False, mtime_ns=remote_mtime_ns))
        self.model_builder.set_remote_files([remote_root])

        def staged_root(*, mtime_ns=remote_mtime_ns, extra=False, collision=False, sidecar=False):
            root = SystemFile("release", 10, True)
            leaf = SystemFile("episode.mkv", 10, False, is_staging=True, mtime_ns=mtime_ns)
            leaf.has_staging_collision = collision
            leaf.status_sidecar_ready = sidecar
            root.add_child(leaf)
            if extra:
                root.add_child(SystemFile("untrusted.bin", 1, False, is_staging=True, mtime_ns=1))
            return root

        self.model_builder.set_local_files([staged_root()])
        self.assertTrue(self.model_builder.has_complete_local_coverage("release"))
        self.assertTrue(self.model_builder.has_verified_complete_staging_remote_identity("release"))

        # LFTP keeps source mtimes at whole-second precision, so a local
        # leaf within the same second remains a portable source match.
        self.model_builder.set_local_files([staged_root(mtime_ns=remote_mtime_ns + 500_000_000)])
        self.assertTrue(self.model_builder.has_verified_complete_staging_remote_identity("release"))

        for kwargs in (
            {"mtime_ns": remote_mtime_ns + 1_000_000_000},
            {"mtime_ns": None},
            {"extra": True},
            {"collision": True},
            # Scanner logical size can come from a syntactically valid pget
            # map while the physical target remains truncated.
            {"sidecar": True},
        ):
            with self.subTest(**kwargs):
                self.model_builder.set_local_files([staged_root(**kwargs)])
                self.assertFalse(self.model_builder.has_verified_complete_staging_remote_identity("release"))

    def test_verified_complete_staging_identity_allows_verified_final_split_leaf(self):
        remote_root = SystemFile("release", 20, True)
        remote_root.add_child(SystemFile("complete.mkv", 10, False, mtime_ns=1_700_000_000_000_000_000))
        remote_root.add_child(SystemFile("staged.mkv", 10, False, mtime_ns=1_700_000_100_000_000_000))
        local_root = SystemFile("release", 20, True)
        local_root.add_child(SystemFile("complete.mkv", 10, False, mtime_ns=1_700_000_000_000_000_000))
        local_root.add_child(SystemFile(
            "staged.mkv", 10, False, is_staging=True, mtime_ns=1_700_000_100_500_000_000,
        ))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

        self.assertTrue(self.model_builder.has_verified_complete_staging_remote_identity("release"))
        with patch("controller.model_builder.effective_local_covers_completion") as compatibility_coverage:
            split = self.model_builder.build_model().get_file("release")
        compatibility_coverage.assert_not_called()
        self.assertEqual(ModelFile.State.DOWNLOADED, split.state)
        self.assertTrue(split.complete_local_coverage)
        self.assertTrue(split.final_move_pending)

        final_root = SystemFile("release", 20, True)
        final_root.add_child(SystemFile("complete.mkv", 10, False, mtime_ns=1_700_000_000_000_000_000))
        final_root.add_child(SystemFile("staged.mkv", 10, False, mtime_ns=1_700_000_100_000_000_000))
        self.model_builder.set_local_files([final_root])
        settled = self.model_builder.build_model().get_file("release")
        self.assertEqual(ModelFile.State.DOWNLOADED, settled.state)
        self.assertFalse(settled.final_move_pending)

    def test_scanned_staging_placement_displays_moving_until_expected_leaf_is_in_final(self):
        pair, root = "pair", "Library"
        file_id = ModelFile.build_file_id(root, pair)
        staged_leaf = "release/payload.bin"
        stamp = 1_700_000_000_000_000_000
        cases = ("ready", "selected-proof", "unknown", "expired-proof", "parent-stop", "child-stop",
                 "failed-move", "incomplete", "wrong-mtime", "unmatched-payload", "collision",
                 "settled", "retained-warm", "retained-new-session", "retained-local-change",
                 "retained-remote-change", "retained-stop", "retained-local-absence")
        for case in cases:
            with self.subTest(case=case), tempfile.TemporaryDirectory() as work:
                work = Path(work)
                remote, final, stage = (work / name for name in ("remote", "final", "stage"))

                def write(directory, relative, content, mtime=stamp):
                    path = directory / root / relative
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_bytes(content)
                    os.utime(path, ns=(mtime, mtime))
                    return path

                write(remote, "saved.bin", b"saved", stamp + 123_456_789)
                write(remote, staged_leaf, b"complete", stamp + 123_456_789)
                write(final, "saved.bin", b"saved")
                write(final, "history/archive.bin", b"historical")
                (stage / root / "history/empty").mkdir(parents=True)
                staged = write(stage, staged_leaf, b"part" if case == "incomplete" else b"complete",
                               stamp + 1_000_000_000 if case == "wrong-mtime" else stamp)
                if case == "unmatched-payload":
                    write(stage, "history/unmatched.bin", b"unknown")
                if case == "collision":
                    write(final, staged_leaf, b"something else")
                if case == "settled":
                    placed = final / root / staged_leaf
                    placed.parent.mkdir()
                    staged.rename(placed)

                def scan(path, **kwargs):
                    return MultiPathLocalScanner([LocalScanner(str(path), path_pair_id=pair,
                                                               use_temp_file=True, **kwargs)]).scan()[0]

                builder = ModelBuilder()
                builder.set_remote_files([scan(remote)])
                local = scan(final, staging_path=str(stage))
                builder.set_local_files([local])
                kwargs = {}
                if case in ("selected-proof", "unknown", "expired-proof"):
                    builder.set_unknown_local_path_pair_ids({pair})
                    if case != "unknown":
                        builder.adopt_local_root_scan_sources({file_id: (local, "scan", 4)})
                    kwargs = dict(local_scan_session="scan", local_scan_generation=8,
                                  reconciled_remote_path_pair_ids={pair},
                                  local_scan_scope_tokens={pair: ("scan", 4, 5 if case == "expired-proof" else 3)})
                if case == "parent-stop":
                    builder.set_stopped_files({file_id})
                if case == "child-stop":
                    builder.set_stopped_files({ModelFile.build_file_id(root + "/" + staged_leaf, pair)})
                if case == "failed-move":
                    builder.set_move_failed_files({file_id})
                if case.startswith("retained-"):
                    kwargs = dict(local_scan_session="scan", local_scan_generation=8,
                                  reconciled_remote_path_pair_ids={pair})
                    ready = builder.build_model(**kwargs).get_file(file_id)
                    self.assertTrue(ready.final_move_pending)
                    builder.set_unknown_local_path_pair_ids({pair})
                    kwargs["local_scan_generation"] = 9
                    if case == "retained-new-session":
                        kwargs["local_scan_session"] = "next-scan"
                    elif case == "retained-local-change":
                        os.utime(staged, ns=(stamp + 300_000_000,) * 2)
                        builder.set_local_files([scan(final, staging_path=str(stage))])
                    elif case == "retained-remote-change":
                        os.utime(remote / root / staged_leaf, ns=(stamp + 987_654_321,) * 2)
                        builder.set_remote_files([scan(remote)])
                    elif case == "retained-stop":
                        builder.set_stopped_files({file_id})
                    elif case == "retained-local-absence":
                        builder.set_local_files([])

                row = builder.build_model(**kwargs).get_file(file_id)
                serialized = SerializeModel._SerializeModel__model_file_to_json_dict(row)
                if case in ("ready", "selected-proof", "retained-warm"):
                    self.assertFalse(builder.has_verified_complete_staging_remote_identity(file_id))
                    self.assertEqual(((file_id, staged_leaf),), builder.get_finalizable_staging_leaf_candidates())
                    self.assertEqual(ModelFile.State.DEFAULT, row.state)
                    self.assertTrue(serialized["complete_local_coverage"])
                    self.assertTrue(serialized["final_move_pending"])
                    self.assertEqual(13, serialized["transferred_size"])
                    self.assertEqual(23, serialized["display_transferred_size"])
                else:
                    self.assertFalse(serialized["final_move_pending"])
                    if case == "settled":
                        self.assertTrue(serialized["complete_local_coverage"])
                        self.assertEqual(23, serialized["display_transferred_size"])
                    if case == "retained-stop":
                        builder.set_stopped_files(set())
                        self.assertFalse(builder.build_model(**kwargs).get_file(file_id).final_move_pending)

    def test_verified_staging_identity_is_root_scoped_and_rejects_local_only_siblings(self):
        remote_root = SystemFile("Software", 10, True)
        remote_root.path_pair_id = "software-pair"
        remote_root.add_child(SystemFile("payload.dat", 10, False, mtime_ns=1_700_000_100_000_000_000))
        unknown_remote_sibling = SystemFile("Unrelated", 5, False)
        unknown_remote_sibling.path_pair_id = "software-pair"
        local_root = SystemFile("Software", 10, True)
        local_root.path_pair_id = "software-pair"
        local_root.add_child(SystemFile(
            "payload.dat", 10, False, is_staging=True, mtime_ns=1_700_000_100_500_000_000,
        ))
        self.model_builder.set_remote_files([remote_root, unknown_remote_sibling])
        self.model_builder.set_local_files([local_root])
        target_id = ModelFile.build_file_id("Software", "software-pair")

        self.assertTrue(self.model_builder.has_verified_complete_staging_remote_identity(target_id))

        mixed_local_root = SystemFile("Software", 30, True)
        mixed_local_root.path_pair_id = "software-pair"
        mixed_local_root.add_child(SystemFile("Installer.exe", 10, False, mtime_ns=1_700_000_000_000_000_000))
        mixed_local_root.add_child(SystemFile("README.txt", 10, False, mtime_ns=1_700_000_050_000_000_000))
        mixed_local_root.add_child(SystemFile(
            "payload.dat", 10, False, is_staging=True, mtime_ns=1_700_000_100_500_000_000,
        ))
        self.model_builder.set_local_files([mixed_local_root])
        self.assertFalse(self.model_builder.has_verified_complete_staging_remote_identity(target_id))

        stale_root = SystemFile("Software", 10, True)
        stale_root.path_pair_id = "software-pair"
        stale_root.add_child(SystemFile(
            "payload.dat", 10, False, is_staging=True, mtime_ns=1_700_000_101_000_000_000,
        ))
        self.model_builder.set_local_files([stale_root])
        self.assertFalse(self.model_builder.has_verified_complete_staging_remote_identity(target_id))

        self.model_builder.set_local_files([])
        self.assertFalse(self.model_builder.has_verified_complete_staging_remote_identity(target_id))

    def test_verified_staging_identity_accepts_scanned_final_only_siblings_and_rejects_staged_empty_dir(self):
        with tempfile.TemporaryDirectory() as local_path, tempfile.TemporaryDirectory() as staging_path:
            local_root_path = os.path.join(local_path, "Software")
            staging_root_path = os.path.join(staging_path, "Software")
            os.makedirs(os.path.join(local_root_path, "final-empty"))
            os.makedirs(os.path.join(local_root_path, "final-nested"))
            Path(os.path.join(local_root_path, "final-nested", "readme.txt")).write_bytes(b"final")
            os.makedirs(staging_root_path)
            payload_path = os.path.join(staging_root_path, "payload.dat")
            Path(payload_path).write_bytes(b"payload")
            payload_mtime_ns = 1_700_000_100_500_000_000
            os.utime(payload_path, ns=(payload_mtime_ns, payload_mtime_ns))

            remote_root = SystemFile("Software", 7, True)
            remote_root.path_pair_id = "software-pair"
            remote_root.add_child(SystemFile(
                "payload.dat", 7, False, mtime_ns=1_700_000_100_000_000_000,
            ))
            unknown_remote_sibling = SystemFile("Other", 1, False)
            unknown_remote_sibling.path_pair_id = "software-pair"
            target_id = ModelFile.build_file_id("Software", "software-pair")
            self.model_builder.set_remote_files([remote_root, unknown_remote_sibling])
            self.assertEqual({"payload.dat"}, {child.name for child in remote_root.iter_children()})
            self.assertEqual({"final-empty", "final-nested"}, set(os.listdir(local_root_path)))
            self.assertEqual({"payload.dat"}, set(os.listdir(staging_root_path)))

            def scanned_root():
                roots = MultiPathLocalScanner([LocalScanner(
                    local_path,
                    use_temp_file=False,
                    staging_path=staging_path,
                    path_pair_id="software-pair",
                    path_pair_name="Software",
                )]).scan()
                self.assertEqual(["Software"], [root.name for root in roots])
                return roots[0]

            merged_root = scanned_root()
            children = {child.name: child for child in merged_root.iter_children()}
            self.assertIs(False, children["final-empty"].has_staging_origin)
            self.assertIs(False, children["final-nested"].has_staging_origin)
            self.assertTrue(children["payload.dat"].is_staging)
            self.assertIs(True, children["payload.dat"].has_staging_origin)
            serialized_root = SystemFile.from_dict(merged_root.to_dict())
            serialized_children = {child.name: child for child in serialized_root.iter_children()}
            self.assertIs(False, serialized_children["final-empty"].has_staging_origin)
            self.model_builder.set_local_files([serialized_root])
            self.assertTrue(self.model_builder.has_verified_complete_staging_remote_identity(target_id))

            os.makedirs(os.path.join(staging_root_path, "final-nested"))
            extra_payload = os.path.join(staging_root_path, "final-nested", "extra.dat")
            Path(extra_payload).write_bytes(b"unexpected staging")
            self.model_builder.set_local_files([scanned_root()])
            self.assertFalse(self.model_builder.has_verified_complete_staging_remote_identity(target_id))
            os.unlink(extra_payload)
            os.rmdir(os.path.join(staging_root_path, "final-nested"))

            # A same-name empty staging directory is physically indistinguishable
            # after reduction unless its merge origin survives in the source tree.
            os.makedirs(os.path.join(staging_root_path, "final-empty"))
            staged_empty_root = scanned_root()
            staged_empty = next(child for child in staged_empty_root.iter_children()
                                if child.name == "final-empty")
            self.assertIs(True, staged_empty.has_staging_origin)
            self.model_builder.set_local_files([staged_empty_root])
            self.assertFalse(self.model_builder.has_verified_complete_staging_remote_identity(target_id))

            # A legacy/unsupported source has no final-only proof and stays unknown.
            legacy_root = scanned_root()
            legacy_empty = next(child for child in legacy_root.iter_children()
                                if child.name == "final-empty")
            legacy_empty.has_staging_origin = None
            self.model_builder.set_local_files([legacy_root])
            self.assertFalse(self.model_builder.has_verified_complete_staging_remote_identity(target_id))

    def test_build_recent_live_snapshot_promotes_full_size_staging_copy_after_live_status_disappears(self):
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("archive.zip", 1000, False)])
        self.model_builder.set_local_files([SystemFile("archive.zip", 1000, False, is_staging=True)])
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots["archive.zip"] = \
            _RecentLiveTransferSnapshot(
                root_file_id="archive.zip",
                size_local=990,
                percent_local=99,
                speed=1000,
                eta=1
            )

        model = self.model_builder.build_model()
        file_archive = model.get_file("archive.zip")
        self.assertEqual(ModelFile.State.DOWNLOADED, file_archive.state)
        self.assertEqual(1000, file_archive.transferred_size)
        self.assertEqual(100, file_archive.download_progress)
        self.assertIsNone(file_archive.downloading_speed)
        self.assertIsNone(file_archive.eta)
        self.assertNotIn("archive.zip", self.model_builder._ModelBuilder__recent_live_transfer_snapshots)

    def test_build_running_staging_file_does_not_promote_to_downloaded_while_live_progress_is_active(self):
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("archive.zip", 1000, False)])
        self.model_builder.set_local_files([SystemFile("archive.zip", 1000, False, is_staging=True)])
        self.model_builder.set_active_files([SystemFile("archive.zip", 975, False)])
        self.model_builder.set_extracted_files({"archive.zip"})

        running_status = LftpJobStatus(
            0,
            LftpJobStatus.Type.PGET,
            LftpJobStatus.State.RUNNING,
            "archive.zip",
            ""
        )
        running_status.total_transfer_state = LftpJobStatus.TransferState(975, 1000, 97, 1000, 0)
        self.model_builder.set_lftp_statuses([running_status])

        model = self.model_builder.build_model()
        file_archive = model.get_file("archive.zip")
        self.assertEqual(ModelFile.State.DOWNLOADING, file_archive.state)
        self.assertEqual(975, file_archive.transferred_size)
        self.assertEqual(97, file_archive.download_progress)
        self.assertEqual(1000, file_archive.local_size)

    def test_build_staging_child_without_transfer_bytes_does_not_break_parent_rollup(self):
        self.model_builder.clear()
        remote_root = SystemFile("root", 1000, True)
        remote_child = SystemFile("child", 1000, False)
        remote_root.add_child(remote_child)

        local_root = SystemFile("root", 1000, True)
        local_child = SystemFile("child", 1000, False, is_staging=True)
        local_root.add_child(local_child)

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

        model = self.model_builder.build_model()
        built_root = model.get_file("root")
        built_child = built_root.get_children()[0]

        self.assertEqual(0, built_root.transferred_size)
        self.assertIsNone(built_child.transferred_size)

    def test_build_stopped_final_root_file_promotes_to_downloaded_when_authoritative_local_is_complete(self):
        self.model_builder.clear()
        remote_file = SystemFile("a", 1000, False)
        local_file = SystemFile("a", 1000, False)
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots["a"] = _RecentLiveTransferSnapshot(
            root_file_id="a",
            size_local=650,
            percent_local=65,
            speed=1000,
            eta=5
        )
        self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots["a"] = _RecentLiveTransferSnapshot(
            root_file_id="a",
            size_local=650,
            percent_local=65,
            speed=None,
            eta=None
        )
        self.model_builder.set_stopped_files({"a"})

        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DOWNLOADED, file_a.state)
        self.assertEqual(1000, file_a.transferred_size)
        self.assertEqual(100, file_a.download_progress)
        self.assertNotIn("a", self.model_builder._ModelBuilder__recent_live_transfer_snapshots)
        self.assertNotIn("a", self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)
        self.assertFalse(self.model_builder.has_changes())

    def test_build_publishes_and_refreshes_explicit_stop_authority(self):
        self.model_builder.clear()
        remote_file = SystemFile("complete.bin", 100, False)
        local_file = SystemFile("complete.bin", 100, False)
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        self.model_builder.set_stopped_files({"complete.bin"})

        stopped_model = self.model_builder.build_model()
        stopped_file = stopped_model.get_file("complete.bin")
        self.assertTrue(stopped_file.explicitly_stopped)
        self.assertEqual(ModelFile.State.DOWNLOADED, stopped_file.state)
        self.assertEqual("stopped", Controller._model_record_visible_state(stopped_file))

        summary_controller = Controller.__new__(Controller)
        summary_controller._Controller__model_reads = ModelReads()
        summary_controller._Controller__model = stopped_model
        summary_controller._Controller__model_lock = RLock()
        summary_controller._Controller__reconciled_local_path_pair_ids = set()
        summary_controller._Controller__reconciled_remote_path_pair_ids = set()
        summary = summary_controller.get_model_summary()["path_pairs"][0]
        self.assertEqual(0, summary["completed_count"])
        self.assertEqual(1, summary["visible_state_counts"]["stopped"])

        self.model_builder.set_stopped_files(set())
        refreshed_model = self.model_builder.build_model()
        self.assertFalse(refreshed_model.get_file("complete.bin").explicitly_stopped)

    def test_build_running_file_promotes_to_downloaded_when_active_scan_only_has_staging_copy(self):
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 1000, False)])
        self.model_builder.set_local_files([SystemFile("a", 1000, False)])
        self.model_builder.set_active_files([SystemFile("a", 975, False, is_staging=True)])

        running_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        running_status.total_transfer_state = LftpJobStatus.TransferState(975, 1000, 99, 1000, 0)
        self.model_builder.set_lftp_statuses([running_status])

        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DOWNLOADED, file_a.state)
        self.assertEqual(1000, file_a.local_size)
        self.assertEqual(1000, file_a.transferred_size)
        self.assertEqual(100, file_a.download_progress)
        self.assertIsNone(file_a.downloading_speed)
        self.assertIsNone(file_a.eta)

    def test_build_running_file_prefers_staging_copy_when_remote_timestamp_indicates_newer_content(self):
        self.model_builder.clear()
        self.model_builder.set_remote_files([
            SystemFile(
                "a", 1000, False, time_modified=datetime(2026, 3, 26, 12, 0, 0), mtime_ns=2000000000
            )
        ])
        self.model_builder.set_local_files([
            SystemFile(
                "a", 1000, False, time_modified=datetime(2026, 3, 25, 12, 0, 0), mtime_ns=1000000000
            )
        ])
        self.model_builder.set_active_files([SystemFile("a", 100, False, is_staging=True)])

        running_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        running_status.total_transfer_state = LftpJobStatus.TransferState(100, 1000, 10, 1000, 1)
        self.model_builder.set_lftp_statuses([running_status])

        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DOWNLOADING, file_a.state)
        self.assertEqual(100, file_a.local_size)
        self.assertEqual(100, file_a.transferred_size)
        self.assertEqual(10, file_a.download_progress)
        self.assertEqual(1000, file_a.downloading_speed)
        self.assertEqual(1, file_a.eta)

    def test_build_stopped_file_prefers_retained_snapshot_over_larger_local_scan_size(self):
        self.model_builder.clear()
        remote_file = SystemFile("verifier-stop-regression-1g.bin", 1073741824, False)
        local_file = SystemFile("verifier-stop-regression-1g.bin", 1067800592, False)
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots["verifier-stop-regression-1g.bin"] = \
            _RecentLiveTransferSnapshot(
                root_file_id="verifier-stop-regression-1g.bin",
                size_local=1044601281,
                percent_local=97,
                speed=None,
                eta=None
            )
        self.model_builder.set_stopped_files({"verifier-stop-regression-1g.bin"})

        model = self.model_builder.build_model()
        file_bin = model.get_file("verifier-stop-regression-1g.bin")
        self.assertEqual(ModelFile.State.DEFAULT, file_bin.state)
        self.assertEqual(1067800592, file_bin.local_size)
        self.assertEqual(1044601281, file_bin.transferred_size)
        self.assertEqual(97, file_bin.download_progress)
        self.assertFalse(self.model_builder.has_changes())

    def test_build_stopped_file_keeps_retained_snapshot_when_local_scan_grows_without_live_status(self):
        self.model_builder.clear()
        file_name = "verifier-stop-regression-1g.bin"
        self.model_builder.set_remote_files([SystemFile(file_name, 1073741824, False)])
        self.model_builder.set_local_files([SystemFile(file_name, 1044601281, False)])
        self.model_builder.set_stopped_files({file_name})

        stopped_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
        stopped_status.total_transfer_state = LftpJobStatus.TransferState(1044601281, 1073741824, 97, 1000, 5)
        self.model_builder.set_lftp_statuses([stopped_status])

        stopped_model = self.model_builder.build_model()
        stopped_file = stopped_model.get_file(file_name)
        self.assertEqual(ModelFile.State.DEFAULT, stopped_file.state)
        self.assertEqual(1044601281, stopped_file.transferred_size)
        self.assertEqual(97, stopped_file.download_progress)

        self.model_builder.set_lftp_statuses([])
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots.pop(file_name, None)
        self.model_builder.set_local_files([SystemFile(file_name, 1067800592, False)])

        rebuilt_model = self.model_builder.build_model()
        rebuilt_file = rebuilt_model.get_file(file_name)
        self.assertEqual(ModelFile.State.DEFAULT, rebuilt_file.state)
        self.assertEqual(1067800592, rebuilt_file.local_size)
        self.assertEqual(1044601281, rebuilt_file.transferred_size)
        self.assertEqual(97, rebuilt_file.download_progress)
        self.assertIsNone(rebuilt_file.downloading_speed)
        self.assertIsNone(rebuilt_file.eta)
        self.assertFalse(self.model_builder.has_changes())

    def test_build_stopped_file_keeps_retained_snapshot_when_only_queued_status_remains(self):
        self.model_builder.clear()
        file_name = "verifier-stop-regression-1g.bin"
        self.model_builder.set_remote_files([SystemFile(file_name, 1073741824, False)])
        self.model_builder.set_local_files([SystemFile(file_name, 1067800592, False)])
        self.model_builder.set_stopped_files({file_name})

        stopped_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
        stopped_status.total_transfer_state = LftpJobStatus.TransferState(1044601281, 1073741824, 97, 1000, 5)
        self.model_builder.set_lftp_statuses([stopped_status])
        self.model_builder.build_model()

        self.model_builder._ModelBuilder__recent_live_transfer_snapshots.pop(file_name, None)
        self.model_builder.set_local_files([SystemFile(file_name, 1067800592, False)])
        self.model_builder.set_lftp_statuses([
            LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, file_name, "")
        ])

        rebuilt_model = self.model_builder.build_model()
        rebuilt_file = rebuilt_model.get_file(file_name)
        self.assertEqual(ModelFile.State.DEFAULT, rebuilt_file.state)
        self.assertEqual(1067800592, rebuilt_file.local_size)
        self.assertEqual(1044601281, rebuilt_file.transferred_size)
        self.assertEqual(97, rebuilt_file.download_progress)
        self.assertIsNone(rebuilt_file.downloading_speed)
        self.assertIsNone(rebuilt_file.eta)
        self.assertFalse(self.model_builder.has_changes())

    def test_build_stopped_file_promotes_recent_live_floor_after_stop_status_disappears(self):
        self.model_builder.clear()
        file_name = "same.mkv"
        path_pair_id = "movies"
        qualified_file_id = ModelFile.build_file_id(file_name, path_pair_id)
        remote_file = SystemFile(file_name, 1000, False)
        remote_file.path_pair_id = path_pair_id
        local_file = SystemFile(file_name, 650, False)
        local_file.path_pair_id = path_pair_id
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])

        running_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
        running_status.path_pair_id = path_pair_id
        running_status.total_transfer_state = LftpJobStatus.TransferState(770, 1000, 77, 2000, 4)
        self.model_builder.set_lftp_statuses([running_status])

        running_model = self.model_builder.build_model()
        running_file = running_model.get_file(qualified_file_id)
        self.assertEqual(ModelFile.State.DOWNLOADING, running_file.state)
        self.assertEqual(770, running_file.transferred_size)
        self.assertEqual(77, running_file.download_progress)

        # A legacy status/root alias must be canonicalized when the stopped
        # row promotes its recent-live snapshot.
        recent_snapshot = self.model_builder._ModelBuilder__recent_live_transfer_snapshots.pop(
            qualified_file_id
        )
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[file_name] = replace(
            recent_snapshot, root_file_id=file_name,
        )

        # The real stop path clears LFTP status after setting the stop marker.
        self.model_builder.set_stopped_files({qualified_file_id})
        self.model_builder.set_lftp_statuses([])

        stopped_model = self.model_builder.build_model()
        stopped_file = stopped_model.get_file(qualified_file_id)
        self.assertEqual(ModelFile.State.DEFAULT, stopped_file.state)
        self.assertEqual(770, stopped_file.transferred_size)
        self.assertEqual(77, stopped_file.download_progress)
        self.assertIn(qualified_file_id, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)
        self.assertNotIn(file_name, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)
        self.assertIn(qualified_file_id, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)
        self.assertNotIn(file_name, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)

        self.model_builder.set_stopped_files(set())
        queued_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, file_name, "")
        queued_status.path_pair_id = path_pair_id
        self.model_builder.set_lftp_statuses([queued_status])

        queued_model = self.model_builder.build_model()
        queued_file = queued_model.get_file(qualified_file_id)
        self.assertEqual(ModelFile.State.QUEUED, queued_file.state)
        self.assertEqual(770, queued_file.transferred_size)
        self.assertEqual(77, queued_file.download_progress)
        self.assertNotIn(qualified_file_id, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)

        lower_resume_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
        lower_resume_status.path_pair_id = path_pair_id
        lower_resume_status.total_transfer_state = LftpJobStatus.TransferState(730, 1000, 73, 1800, 5)
        self.model_builder.set_lftp_statuses([lower_resume_status])

        resumed_model = self.model_builder.build_model()
        resumed_file = resumed_model.get_file(qualified_file_id)
        self.assertEqual(ModelFile.State.DOWNLOADING, resumed_file.state)
        self.assertEqual(770, resumed_file.transferred_size)
        self.assertEqual(77, resumed_file.download_progress)
        self.assertEqual(1800, resumed_file.downloading_speed)
        self.assertEqual(5, resumed_file.eta)

        caught_up_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
        caught_up_status.path_pair_id = path_pair_id
        caught_up_status.total_transfer_state = LftpJobStatus.TransferState(780, 1000, 78, 1800, 5)
        self.model_builder.set_lftp_statuses([caught_up_status])

        caught_up_model = self.model_builder.build_model()
        caught_up_file = caught_up_model.get_file(qualified_file_id)
        self.assertEqual(780, caught_up_file.transferred_size)
        self.assertEqual(78, caught_up_file.download_progress)
        self.assertNotIn(qualified_file_id, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)

    def test_build_stopped_promotion_isolated_for_duplicate_path_pairs(self):
        self.model_builder.clear()
        file_name = "same.mkv"
        movies_file_id = ModelFile.build_file_id(file_name, "movies")
        tv_file_id = ModelFile.build_file_id(file_name, "tv")
        remote_files = []
        local_files = []
        running_statuses = []
        for path_pair_id, local_size, transferred_size, percent in (
            ("movies", 650, 770, 77),
            ("tv", 750, 880, 88),
        ):
            remote_file = SystemFile(file_name, 1000, False)
            remote_file.path_pair_id = path_pair_id
            local_file = SystemFile(file_name, local_size, False)
            local_file.path_pair_id = path_pair_id
            remote_files.append(remote_file)
            local_files.append(local_file)
            running_status = LftpJobStatus(
                0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, ""
            )
            running_status.path_pair_id = path_pair_id
            running_status.total_transfer_state = LftpJobStatus.TransferState(
                transferred_size, 1000, percent, 1800, 5
            )
            running_statuses.append(running_status)
        self.model_builder.set_remote_files(remote_files)
        self.model_builder.set_local_files(local_files)
        self.model_builder.set_lftp_statuses(running_statuses)
        self.model_builder.build_model()

        self.model_builder.set_stopped_files({movies_file_id})
        self.model_builder.set_lftp_statuses([])

        stopped_model = self.model_builder.build_model()
        stopped_movies = stopped_model.get_file(movies_file_id)
        stopped_tv = stopped_model.get_file(tv_file_id)
        self.assertEqual(ModelFile.State.DEFAULT, stopped_movies.state)
        self.assertEqual(770, stopped_movies.transferred_size)
        self.assertEqual(77, stopped_movies.download_progress)
        self.assertEqual(ModelFile.State.DOWNLOADING, stopped_tv.state)
        self.assertEqual(880, stopped_tv.transferred_size)
        self.assertEqual(88, stopped_tv.download_progress)
        self.assertEqual(
            {movies_file_id},
            set(self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)
        )
        self.assertNotIn(tv_file_id, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)

        self.model_builder.set_stopped_files(set())
        queued_movies = LftpJobStatus(
            0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, file_name, ""
        )
        queued_movies.path_pair_id = "movies"
        self.model_builder.set_lftp_statuses([queued_movies])
        queued_model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.QUEUED, queued_model.get_file(movies_file_id).state)
        self.assertEqual(770, queued_model.get_file(movies_file_id).transferred_size)
        self.assertEqual(77, queued_model.get_file(movies_file_id).download_progress)
        self.assertIn(movies_file_id, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)
        self.assertNotIn(tv_file_id, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)

        lower_movies = LftpJobStatus(
            0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, ""
        )
        lower_movies.path_pair_id = "movies"
        lower_movies.total_transfer_state = LftpJobStatus.TransferState(730, 1000, 73, 1700, 6)
        self.model_builder.set_lftp_statuses([lower_movies])
        resumed_model = self.model_builder.build_model()
        resumed_movies = resumed_model.get_file(movies_file_id)
        self.assertEqual(770, resumed_movies.transferred_size)
        self.assertEqual(77, resumed_movies.download_progress)
        self.assertIn(movies_file_id, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)
        self.assertNotIn(tv_file_id, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)

        caught_up_movies = LftpJobStatus(
            0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, ""
        )
        caught_up_movies.path_pair_id = "movies"
        caught_up_movies.total_transfer_state = LftpJobStatus.TransferState(780, 1000, 78, 1700, 6)
        self.model_builder.set_lftp_statuses([caught_up_movies])
        caught_up_model = self.model_builder.build_model()
        self.assertEqual(780, caught_up_model.get_file(movies_file_id).transferred_size)
        self.assertEqual(78, caught_up_model.get_file(movies_file_id).download_progress)
        self.assertNotIn(movies_file_id, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)
        self.assertNotIn(tv_file_id, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)

    def test_build_resumed_running_state_allows_zero_reset_after_promoted_stop_floor(self):
        self.model_builder.clear()
        file_name = "reset-after-stop.bin"
        path_pair_id = "movies"
        qualified_file_id = self.__set_transfer_sources(file_name, path_pair_id)

        running_status = LftpJobStatus(
            0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, ""
        )
        running_status.path_pair_id = path_pair_id
        running_status.total_transfer_state = LftpJobStatus.TransferState(770, 1000, 77, 1800, 5)
        self.model_builder.set_lftp_statuses([running_status])
        self.model_builder.build_model()

        self.model_builder.set_stopped_files({qualified_file_id})
        self.model_builder.set_lftp_statuses([])
        stopped_model = self.model_builder.build_model()
        self.assertEqual(770, stopped_model.get_file(qualified_file_id).transferred_size)
        self.assertEqual(77, stopped_model.get_file(qualified_file_id).download_progress)
        self.assertIn(qualified_file_id, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)

        self.model_builder.set_stopped_files(set())
        queued_status = LftpJobStatus(
            0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, file_name, ""
        )
        queued_status.path_pair_id = path_pair_id
        self.model_builder.set_lftp_statuses([queued_status])
        queued_model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.QUEUED, queued_model.get_file(qualified_file_id).state)
        self.assertEqual(770, queued_model.get_file(qualified_file_id).transferred_size)
        self.assertEqual(77, queued_model.get_file(qualified_file_id).download_progress)

        zero_local_file = SystemFile(file_name, 0, False)
        zero_local_file.path_pair_id = path_pair_id
        self.model_builder.set_local_files([zero_local_file])
        reset_status = LftpJobStatus(
            0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, ""
        )
        reset_status.path_pair_id = path_pair_id
        reset_status.total_transfer_state = LftpJobStatus.TransferState(0, 1000, 0, 1800, 5)
        self.model_builder.set_lftp_statuses([reset_status])

        reset_model = self.model_builder.build_model()
        reset_file = reset_model.get_file(qualified_file_id)
        self.assertEqual(ModelFile.State.DOWNLOADING, reset_file.state)
        self.assertEqual(0, reset_file.transferred_size)
        self.assertEqual(0, reset_file.download_progress)
        self.assertEqual(1800, reset_file.downloading_speed)
        self.assertEqual(5, reset_file.eta)
        self.assertNotIn(qualified_file_id, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)

    def test_build_resumed_running_state_keeps_retained_stopped_snapshot_until_progress_catches_up(self):
        self.model_builder.clear()
        file_name = "verifier-stop-regression-1g.bin"
        self.model_builder.set_remote_files([SystemFile(file_name, 1073741824, False)])
        self.model_builder.set_local_files([SystemFile(file_name, 1067800592, False)])
        self.model_builder.set_stopped_files({file_name})

        stopped_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
        stopped_status.total_transfer_state = LftpJobStatus.TransferState(1044601281, 1073741824, 97, 1000, 5)
        self.model_builder.set_lftp_statuses([stopped_status])

        model = self.model_builder.build_model()
        file_bin = model.get_file(file_name)
        self.assertEqual(ModelFile.State.DEFAULT, file_bin.state)
        self.assertEqual(1044601281, file_bin.transferred_size)
        self.assertEqual(97, file_bin.download_progress)

        self.model_builder.set_stopped_files(set())
        queued_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, file_name, "")
        self.model_builder.set_lftp_statuses([queued_status])

        model = self.model_builder.build_model()
        file_bin = model.get_file(file_name)
        self.assertEqual(ModelFile.State.QUEUED, file_bin.state)
        self.assertEqual(1067800592, file_bin.transferred_size)
        self.assertIsNone(file_bin.download_progress)

        regressing_resume_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
        regressing_resume_status.total_transfer_state = LftpJobStatus.TransferState(1033895936, 1073741824, 96, 1000, 5)
        self.model_builder.set_lftp_statuses([regressing_resume_status])

        model = self.model_builder.build_model()
        file_bin = model.get_file(file_name)
        self.assertEqual(ModelFile.State.DOWNLOADING, file_bin.state)
        self.assertEqual(1044601281, file_bin.transferred_size)
        self.assertEqual(97, file_bin.download_progress)
        self.assertEqual(1000, file_bin.downloading_speed)
        self.assertEqual(5, file_bin.eta)

        caught_up_resume_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
        caught_up_resume_status.total_transfer_state = LftpJobStatus.TransferState(1058013184, 1073741824, 99, 1000, 5)
        self.model_builder.set_lftp_statuses([caught_up_resume_status])

        model = self.model_builder.build_model()
        file_bin = model.get_file(file_name)
        self.assertEqual(ModelFile.State.DOWNLOADING, file_bin.state)
        self.assertEqual(1058013184, file_bin.transferred_size)
        self.assertEqual(99, file_bin.download_progress)

    def test_build_resumed_running_state_keeps_retained_stopped_snapshot_through_missing_remote_window(self):
        self.model_builder.clear()
        file_name = "verifier-stop-regression-1g.bin"
        self.model_builder.set_remote_files([SystemFile(file_name, 1073741824, False)])
        self.model_builder.set_local_files([SystemFile(file_name, 1044601281, False)])
        self.model_builder.set_stopped_files({file_name})

        stopped_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
        stopped_status.total_transfer_state = LftpJobStatus.TransferState(1044601281, 1073741824, 97, 1000, 5)
        self.model_builder.set_lftp_statuses([stopped_status])

        model = self.model_builder.build_model()
        file_bin = model.get_file(file_name)
        self.assertEqual(ModelFile.State.DEFAULT, file_bin.state)
        self.assertEqual(1044601281, file_bin.transferred_size)
        self.assertEqual(97, file_bin.download_progress)

        self.model_builder.set_remote_files([])
        self.model_builder.set_lftp_statuses([])

        missing_remote_model = self.model_builder.build_model()
        missing_remote_file = missing_remote_model.get_file(file_name)
        self.assertEqual(ModelFile.State.DEFAULT, missing_remote_file.state)
        self.assertEqual(1044601281, missing_remote_file.local_size)
        self.assertEqual(1044601281, missing_remote_file.transferred_size)
        self.assertEqual(97, missing_remote_file.download_progress)
        self.assertFalse(self.model_builder.has_changes())

        self.model_builder.set_remote_files([SystemFile(file_name, 1073741824, False)])
        self.model_builder.set_stopped_files(set())

        queued_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, file_name, "")
        self.model_builder.set_lftp_statuses([queued_status])

        queued_model = self.model_builder.build_model()
        queued_file = queued_model.get_file(file_name)
        self.assertEqual(ModelFile.State.QUEUED, queued_file.state)
        self.assertEqual(1044601281, queued_file.local_size)
        self.assertEqual(1044601281, queued_file.transferred_size)
        self.assertEqual(97, queued_file.download_progress)

        regressing_resume_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
        regressing_resume_status.total_transfer_state = LftpJobStatus.TransferState(1033895936, 1073741824, 96, 1000, 5)
        self.model_builder.set_lftp_statuses([regressing_resume_status])

        resumed_model = self.model_builder.build_model()
        resumed_file = resumed_model.get_file(file_name)
        self.assertEqual(ModelFile.State.DOWNLOADING, resumed_file.state)
        self.assertEqual(1044601281, resumed_file.transferred_size)
        self.assertEqual(97, resumed_file.download_progress)
        self.assertEqual(1000, resumed_file.downloading_speed)
        self.assertEqual(5, resumed_file.eta)

        caught_up_resume_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
        caught_up_resume_status.total_transfer_state = LftpJobStatus.TransferState(1058013184, 1073741824, 99, 1000, 5)
        self.model_builder.set_lftp_statuses([caught_up_resume_status])

        caught_up_model = self.model_builder.build_model()
        caught_up_file = caught_up_model.get_file(file_name)
        self.assertEqual(ModelFile.State.DOWNLOADING, caught_up_file.state)
        self.assertEqual(1058013184, caught_up_file.transferred_size)
        self.assertEqual(99, caught_up_file.download_progress)
        self.assertNotIn(file_name, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)

    def test_build_resumed_running_state_keeps_retained_floor_when_resume_uses_equivalent_root_alias(self):
        self.model_builder.clear()
        file_name = "verifier-stop-alias-regression.bin"
        remote_file = SystemFile(file_name, 1073741824, False)
        remote_file.path_pair_id = "movies"
        local_file = SystemFile(file_name, 1067800592, False)
        local_file.path_pair_id = "movies"
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        qualified_file_id = ModelFile.build_file_id(file_name, "movies")
        self.model_builder.set_stopped_files({qualified_file_id})

        stopped_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
        stopped_status.path_pair_id = "movies"
        stopped_status.total_transfer_state = LftpJobStatus.TransferState(1044601281, 1073741824, 97, 1000, 5)
        self.model_builder.set_lftp_statuses([stopped_status])

        model = self.model_builder.build_model()
        file_bin = model.get_file(qualified_file_id)
        self.assertEqual(ModelFile.State.DEFAULT, file_bin.state)
        self.assertEqual(1044601281, file_bin.transferred_size)
        self.assertEqual(97, file_bin.download_progress)
        self.assertIn(qualified_file_id, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)
        retained = self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots
        retained[qualified_file_id] = replace(retained[qualified_file_id], root_file_id=file_name)

        self.model_builder.set_stopped_files(set())
        self.model_builder.set_remote_files([])
        self.model_builder.set_local_files([])

        queued_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, file_name, "")
        self.model_builder.set_lftp_statuses([queued_status])

        model = self.model_builder.build_model()
        file_bin = model.get_file(file_name)
        self.assertEqual(ModelFile.State.QUEUED, file_bin.state)
        self.assertEqual(1044601281, file_bin.transferred_size)
        self.assertEqual(97, file_bin.download_progress)

        resume_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
        resume_status.total_transfer_state = LftpJobStatus.TransferState(1033895936, 1073741824, 96, 1000, 5)
        self.model_builder.set_lftp_statuses([resume_status])

        model = self.model_builder.build_model()
        file_bin = model.get_file(file_name)
        self.assertEqual(ModelFile.State.DOWNLOADING, file_bin.state)
        self.assertEqual(1044601281, file_bin.transferred_size)
        self.assertEqual(97, file_bin.download_progress)
        self.assertEqual(1000, file_bin.downloading_speed)
        self.assertEqual(5, file_bin.eta)

        caught_up_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
        caught_up_status.total_transfer_state = LftpJobStatus.TransferState(1058013184, 1073741824, 99, 1000, 5)
        self.model_builder.set_lftp_statuses([caught_up_status])

        model = self.model_builder.build_model()
        file_bin = model.get_file(file_name)
        self.assertEqual(1058013184, file_bin.transferred_size)
        self.assertEqual(99, file_bin.download_progress)
        self.assertNotIn(qualified_file_id, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)

    def test_build_resumed_running_state_alias_reuse_skips_ambiguous_duplicate_path_pair_candidates(self):
        self.model_builder.clear()
        file_name = "dup"
        movies_file_id = ModelFile.build_file_id(file_name, "movies")
        tv_file_id = ModelFile.build_file_id(file_name, "tv")
        self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots[movies_file_id] = \
            _RecentLiveTransferSnapshot(
                root_file_id=file_name,
                size_local=750,
                percent_local=75,
                speed=None,
                eta=None
            )
        self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots[tv_file_id] = \
            _RecentLiveTransferSnapshot(
                root_file_id=file_name,
                size_local=850,
                percent_local=85,
                speed=None,
                eta=None
            )

        resume_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
        resume_status.total_transfer_state = LftpJobStatus.TransferState(600, 1000, 60, 1000, 5)
        self.model_builder.set_lftp_statuses([resume_status])

        model = self.model_builder.build_model()
        file_dup = model.get_file(file_name)
        self.assertEqual(ModelFile.State.DOWNLOADING, file_dup.state)
        self.assertEqual(600, file_dup.transferred_size)
        self.assertEqual(60, file_dup.download_progress)
        self.assertIn(movies_file_id, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)
        self.assertIn(tv_file_id, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)

    def test_build_resumed_running_state_prefers_current_file_id_over_alias_when_both_exist(self):
        self.model_builder.clear()
        file_name = "dup"
        qualified_file_id = ModelFile.build_file_id(file_name, "movies")
        remote_file = SystemFile(file_name, 1000, False)
        remote_file.path_pair_id = "movies"
        local_file = SystemFile(file_name, 650, False)
        local_file.path_pair_id = "movies"
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots[file_name] = _RecentLiveTransferSnapshot(
            root_file_id=file_name,
            size_local=900,
            percent_local=90,
            speed=None,
            eta=None,
            lftp_job_id=0,
            lftp_job_type="pget",
        )
        self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots[qualified_file_id] = \
            _RecentLiveTransferSnapshot(
                root_file_id=file_name,
                size_local=750,
                percent_local=75,
                speed=None,
                eta=None,
                lftp_job_id=0,
                lftp_job_type="pget",
            )

        resume_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
        resume_status.path_pair_id = "movies"
        resume_status.total_transfer_state = LftpJobStatus.TransferState(700, 1000, 70, 1000, 5)
        self.model_builder.set_lftp_statuses([resume_status])

        model = self.model_builder.build_model()
        file_dup = model.get_file(qualified_file_id)
        self.assertEqual(ModelFile.State.DOWNLOADING, file_dup.state)
        self.assertEqual(750, file_dup.transferred_size)
        self.assertEqual(75, file_dup.download_progress)

        caught_up_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
        caught_up_status.path_pair_id = "movies"
        caught_up_status.total_transfer_state = LftpJobStatus.TransferState(760, 1000, 76, 1000, 5)
        self.model_builder.set_lftp_statuses([caught_up_status])

        model = self.model_builder.build_model()
        file_dup = model.get_file(qualified_file_id)
        self.assertEqual(760, file_dup.transferred_size)
        self.assertEqual(76, file_dup.download_progress)
        self.assertNotIn(qualified_file_id, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)
        self.assertIn(file_name, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)

    def test_build_resumed_running_state_catch_up_does_not_evict_other_duplicate_path_pair_retained_snapshot(self):
        self.model_builder.clear()
        file_name = "dup"
        movies_file_id = ModelFile.build_file_id(file_name, "movies")
        tv_file_id = ModelFile.build_file_id(file_name, "tv")
        remote_file = SystemFile(file_name, 1000, False)
        remote_file.path_pair_id = "movies"
        local_file = SystemFile(file_name, 650, False)
        local_file.path_pair_id = "movies"
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots[movies_file_id] = \
            _RecentLiveTransferSnapshot(
                root_file_id=file_name,
                size_local=750,
                percent_local=75,
                speed=None,
                eta=None
            )
        self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots[tv_file_id] = \
            _RecentLiveTransferSnapshot(
                root_file_id=file_name,
                size_local=850,
                percent_local=85,
                speed=None,
                eta=None
            )

        caught_up_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
        caught_up_status.path_pair_id = "movies"
        caught_up_status.total_transfer_state = LftpJobStatus.TransferState(760, 1000, 76, 1000, 5)
        self.model_builder.set_lftp_statuses([caught_up_status])

        model = self.model_builder.build_model()
        file_dup = model.get_file(movies_file_id)
        self.assertEqual(760, file_dup.transferred_size)
        self.assertEqual(76, file_dup.download_progress)
        self.assertNotIn(movies_file_id, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)
        self.assertIn(tv_file_id, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)

    def test_build_resumed_running_state_reset_does_not_evict_other_duplicate_path_pair_retained_snapshot(self):
        self.model_builder.clear()
        file_name = "dup"
        movies_file_id = ModelFile.build_file_id(file_name, "movies")
        tv_file_id = ModelFile.build_file_id(file_name, "tv")
        remote_file = SystemFile(file_name, 1000, False)
        remote_file.path_pair_id = "movies"
        local_file = SystemFile(file_name, 0, False)
        local_file.path_pair_id = "movies"
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots[movies_file_id] = \
            _RecentLiveTransferSnapshot(
                root_file_id=file_name,
                size_local=750,
                percent_local=75,
                speed=None,
                eta=None
            )
        self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots[tv_file_id] = \
            _RecentLiveTransferSnapshot(
                root_file_id=file_name,
                size_local=850,
                percent_local=85,
                speed=None,
                eta=None
            )

        reset_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
        reset_status.path_pair_id = "movies"
        reset_status.total_transfer_state = LftpJobStatus.TransferState(0, 1000, 0, 1000, 5)
        self.model_builder.set_lftp_statuses([reset_status])

        model = self.model_builder.build_model()
        file_dup = model.get_file(movies_file_id)
        self.assertEqual(0, file_dup.transferred_size)
        self.assertEqual(0, file_dup.download_progress)
        self.assertNotIn(movies_file_id, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)
        self.assertIn(tv_file_id, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)

    def test_build_resumed_running_state_keeps_percent_floor_when_size_has_caught_up(self):
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 1000, False)])
        self.model_builder.set_local_files([SystemFile("a", 750, False)])
        self.model_builder.set_stopped_files({"a"})

        stopped_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        stopped_status.total_transfer_state = LftpJobStatus.TransferState(750, 1000, 75, 1000, 5)
        self.model_builder.set_lftp_statuses([stopped_status])
        self.model_builder.build_model()

        self.model_builder.set_stopped_files(set())
        queued_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "a", "")
        self.model_builder.set_lftp_statuses([queued_status])
        self.model_builder.build_model()

        resume_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        resume_status.total_transfer_state = LftpJobStatus.TransferState(800, 1000, 74, 1000, 5)
        self.model_builder.set_lftp_statuses([resume_status])

        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DOWNLOADING, file_a.state)
        self.assertEqual(800, file_a.transferred_size)
        self.assertEqual(75, file_a.download_progress)
        self.assertEqual(1000, file_a.downloading_speed)
        self.assertEqual(5, file_a.eta)

        caught_up_percent_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        caught_up_percent_status.total_transfer_state = LftpJobStatus.TransferState(810, 1000, 76, 1000, 5)
        self.model_builder.set_lftp_statuses([caught_up_percent_status])

        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(810, file_a.transferred_size)
        self.assertEqual(76, file_a.download_progress)

    def test_build_resumed_queued_state_keeps_retained_stopped_floor_for_non_authoritative_local_progress(self):
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 1000, False)])
        self.model_builder.set_local_files([SystemFile("a", 650, False, is_staging=True)])
        self.model_builder.set_stopped_files({"a"})

        stopped_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        stopped_status.total_transfer_state = LftpJobStatus.TransferState(750, 1000, 75, 1000, 5)
        self.model_builder.set_lftp_statuses([stopped_status])
        self.model_builder.build_model()

        self.model_builder.set_stopped_files(set())
        queued_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "a", "")
        self.model_builder.set_lftp_statuses([queued_status])

        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.QUEUED, file_a.state)
        self.assertEqual(750, file_a.transferred_size)
        self.assertEqual(75, file_a.download_progress)
        self.assertIsNone(file_a.downloading_speed)
        self.assertIsNone(file_a.eta)

    def test_build_resumed_queued_state_keeps_retained_stopped_floor_for_authoritative_local_progress(self):
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 1000, False)])
        self.model_builder.set_local_files([SystemFile("a", 750, False)])
        self.model_builder.set_stopped_files({"a"})

        stopped_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        stopped_status.total_transfer_state = LftpJobStatus.TransferState(750, 1000, 78, 1000, 5)
        self.model_builder.set_lftp_statuses([stopped_status])
        self.model_builder.build_model()

        self.model_builder.set_stopped_files(set())
        queued_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "a", "")
        self.model_builder.set_lftp_statuses([queued_status])

        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.QUEUED, file_a.state)
        self.assertEqual(750, file_a.transferred_size)
        self.assertEqual(78, file_a.download_progress)
        self.assertIsNone(file_a.downloading_speed)
        self.assertIsNone(file_a.eta)

    def test_build_resumed_queued_state_allows_explicit_zero_reset_after_stop(self):
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 1000, False)])
        self.model_builder.set_local_files([SystemFile("a", 650, False)])
        self.model_builder.set_stopped_files({"a"})

        stopped_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        stopped_status.total_transfer_state = LftpJobStatus.TransferState(750, 1000, 75, 1000, 5)
        self.model_builder.set_lftp_statuses([stopped_status])
        self.model_builder.build_model()

        self.model_builder.set_stopped_files(set())
        self.model_builder.set_local_files([SystemFile("a", 0, False)])
        queued_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "a", "")
        self.model_builder.set_lftp_statuses([queued_status])

        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.QUEUED, file_a.state)
        self.assertEqual(0, file_a.transferred_size)
        self.assertIsNone(file_a.download_progress)
        self.assertIsNone(file_a.downloading_speed)
        self.assertIsNone(file_a.eta)

    def test_build_resumed_running_state_allows_clear_reset_signal_after_stop(self):
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 1000, False)])
        self.model_builder.set_local_files([SystemFile("a", 650, False)])
        self.model_builder.set_stopped_files({"a"})

        stopped_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        stopped_status.total_transfer_state = LftpJobStatus.TransferState(750, 1000, 75, 1000, 5)
        self.model_builder.set_lftp_statuses([stopped_status])
        self.model_builder.build_model()

        self.model_builder.set_stopped_files(set())
        queued_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "a", "")
        self.model_builder.set_lftp_statuses([queued_status])
        self.model_builder.build_model()

        self.model_builder.set_local_files([SystemFile("a", 0, False)])
        reset_resume_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        reset_resume_status.total_transfer_state = LftpJobStatus.TransferState(0, 1000, 0, 1000, 5)
        self.model_builder.set_lftp_statuses([reset_resume_status])

        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DOWNLOADING, file_a.state)
        self.assertEqual(0, file_a.transferred_size)
        self.assertEqual(0, file_a.download_progress)
        self.assertEqual(1000, file_a.downloading_speed)
        self.assertEqual(5, file_a.eta)

    def test_build_resumed_running_state_keeps_retained_floor_for_near_zero_non_zero_percent(self):
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 1000, False)])
        self.model_builder.set_local_files([SystemFile("a", 650, False)])
        self.model_builder.set_stopped_files({"a"})

        stopped_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        stopped_status.total_transfer_state = LftpJobStatus.TransferState(750, 1000, 75, 1000, 5)
        self.model_builder.set_lftp_statuses([stopped_status])
        self.model_builder.build_model()

        self.model_builder.set_stopped_files(set())
        queued_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "a", "")
        self.model_builder.set_lftp_statuses([queued_status])
        self.model_builder.build_model()

        self.model_builder.set_local_files([SystemFile("a", 100, False)])
        near_zero_resume_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        near_zero_resume_status.total_transfer_state = LftpJobStatus.TransferState(100, 1000, 0.004, 1000, 5)
        self.model_builder.set_lftp_statuses([near_zero_resume_status])

        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DOWNLOADING, file_a.state)
        self.assertEqual(750, file_a.transferred_size)
        self.assertEqual(75, file_a.download_progress)
        self.assertEqual(1000, file_a.downloading_speed)
        self.assertEqual(5, file_a.eta)

    def test_build_resumed_running_state_keeps_retained_floor_for_transient_smaller_authoritative_local_sample(self):
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 1000, False)])
        self.model_builder.set_local_files([SystemFile("a", 650, False)])
        self.model_builder.set_stopped_files({"a"})

        stopped_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        stopped_status.total_transfer_state = LftpJobStatus.TransferState(750, 1000, 75, 1000, 5)
        self.model_builder.set_lftp_statuses([stopped_status])
        self.model_builder.build_model()

        self.model_builder.set_stopped_files(set())
        queued_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "a", "")
        self.model_builder.set_lftp_statuses([queued_status])
        self.model_builder.build_model()

        self.model_builder.set_local_files([SystemFile("a", 100, False)])
        regressing_resume_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        regressing_resume_status.total_transfer_state = LftpJobStatus.TransferState(100, 1000, 10, 1000, 5)
        self.model_builder.set_lftp_statuses([regressing_resume_status])

        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DOWNLOADING, file_a.state)
        self.assertEqual(750, file_a.transferred_size)
        self.assertEqual(75, file_a.download_progress)
        self.assertEqual(1000, file_a.downloading_speed)
        self.assertEqual(5, file_a.eta)

    def test_build_running_state_promotes_to_downloaded_when_authoritative_local_file_is_complete(self):
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 1000, False)])
        self.model_builder.set_local_files([SystemFile("a", 1000, False)])

        running_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        running_status.total_transfer_state = LftpJobStatus.TransferState(990, 1000, 99, 1000, 0)
        self.model_builder.set_lftp_statuses([running_status])

        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DOWNLOADED, file_a.state)
        self.assertEqual(1000, file_a.transferred_size)
        self.assertEqual(100, file_a.download_progress)
        self.assertIsNone(file_a.downloading_speed)
        self.assertIsNone(file_a.eta)

    def test_build_stopped_file_retains_snapshot_across_remote_missing_then_reappears(self):
        self.model_builder.clear()
        local_file = SystemFile("a", 650, False)
        self.model_builder.set_local_files([local_file])
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots["a"] = _RecentLiveTransferSnapshot(
            root_file_id="a",
            size_local=650,
            percent_local=65,
            speed=None,
            eta=None
        )
        self.model_builder.set_stopped_files({"a"})

        first_model = self.model_builder.build_model()
        first_file = first_model.get_file("a")
        self.assertEqual(ModelFile.State.DEFAULT, first_file.state)
        self.assertEqual(650, first_file.local_size)
        self.assertEqual(650, first_file.transferred_size)
        self.assertEqual(65, first_file.download_progress)

        self.model_builder.set_remote_files([SystemFile("a", 1000, False)])

        second_model = self.model_builder.build_model()
        second_file = second_model.get_file("a")
        self.assertEqual(ModelFile.State.DEFAULT, second_file.state)
        self.assertEqual(1000, second_file.remote_size)
        self.assertEqual(650, second_file.transferred_size)
        self.assertEqual(65, second_file.download_progress)
        self.assertFalse(self.model_builder.has_changes())

    def test_evict_recent_live_transfer_snapshots_missing_roots_preserves_stopped_snapshot(self):
        self.model_builder.clear()
        local_file = SystemFile("a", 650, False)
        self.model_builder.set_local_files([local_file])
        self.model_builder.set_stopped_files({"a"})
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots["a"] = _RecentLiveTransferSnapshot(
            root_file_id="a",
            size_local=650,
            percent_local=65,
            speed=None,
            eta=None
        )

        self.model_builder.evict_recent_live_transfer_snapshots_missing_roots(set())

        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DEFAULT, file_a.state)
        self.assertEqual(650, file_a.transferred_size)
        self.assertEqual(65, file_a.download_progress)
        self.assertIn("a", self.model_builder._ModelBuilder__recent_live_transfer_snapshots)

    def test_completed_handoff_evicts_only_matching_recent_live_snapshot(self):
        self.model_builder.clear()
        remote_root = SystemFile("release", 1000, True)
        remote_root.add_child(SystemFile("child", 1000, False))
        local_root = SystemFile("release", 740, True)
        local_root.add_child(SystemFile("child", 740, False))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots["release"] = \
            _RecentLiveTransferSnapshot(
                root_file_id="release",
                size_local=750,
                percent_local=99,
                speed=14,
                eta=123,
            )
        child_file_id = os.path.join("release", "child")
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[child_file_id] = \
            _RecentLiveTransferSnapshot(
                root_file_id="release",
                size_local=750,
                percent_local=99,
                speed=14,
                eta=123,
            )

        stale_model = self.model_builder.build_model()
        stale_file = stale_model.get_file("release")
        self.assertEqual(ModelFile.State.DOWNLOADING, stale_file.state)
        self.assertEqual(750, stale_file.transferred_size)
        self.assertEqual(99, stale_file.download_progress)
        self.assertEqual(14, stale_file.downloading_speed)
        self.assertEqual(123, stale_file.eta)
        self.assertIn(child_file_id, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)

        self.model_builder.evict_recent_live_transfer_snapshots_for_completed_file_ids({"release"})

        refreshed_file = self.model_builder.build_model().get_file("release")
        self.assertEqual(ModelFile.State.DEFAULT, refreshed_file.state)
        self.assertEqual(740, refreshed_file.transferred_size)
        self.assertIsNone(refreshed_file.download_progress)
        self.assertIsNone(refreshed_file.downloading_speed)
        self.assertIsNone(refreshed_file.eta)
        self.assertNotIn("release", self.model_builder._ModelBuilder__recent_live_transfer_snapshots)
        self.assertNotIn(child_file_id, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)

    def test_completed_handoff_with_empty_retired_identity_evidence_fails_closed(self):
        """An identity lookup gap retains the snapshot instead of evicting by name."""
        self.model_builder.clear()
        file_id = "active.bin"
        remote = SystemFile(file_id, 100, False, mtime_ns=1)
        local = SystemFile(file_id, 40, False, mtime_ns=1)
        status = LftpJobStatus(
            7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_id, "",
        )
        status.total_transfer_state = LftpJobStatus.TransferState(40, 100, 40, 10, 2)
        self.model_builder.set_remote_files([remote])
        self.model_builder.set_local_files([local])
        self.model_builder.set_lftp_statuses([status])
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[file_id] = \
            _RecentLiveTransferSnapshot(
                file_id, 40, 40, 10, 2, status.id, status.type.value,
            )

        with patch.object(self.model_builder, "_ModelBuilder__completion_snapshot_canonical_claims",
                          side_effect=AssertionError("Missing job evidence must skip the legacy census")):
            self.model_builder.evict_recent_live_transfer_snapshots_for_completed_file_ids(
                {file_id}, retired_job_identities={},
            )

        self.assertIn(file_id, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)
        # A direct legacy compatibility call still has its documented omitted-
        # evidence behavior; the updater never takes this unsafe branch.
        self.model_builder.evict_recent_live_transfer_snapshots_for_completed_file_ids({file_id})
        self.assertNotIn(file_id, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)

    def test_exact_scoped_completion_retires_matching_job_without_legacy_census(self):
        root = ModelFile.build_file_id("release", "movies")
        peer = ModelFile.build_file_id("release", "tv")
        child = ModelFile.build_file_id("release/part", "movies")
        replacement = ModelFile.build_file_id("release/replacement", "movies")
        mirror = LftpJobStatus.Type.MIRROR.value

        def snapshot(root_file_id, job):
            return _RecentLiveTransferSnapshot(root_file_id, 750, 75, 14, 123, job, mirror)

        recent = self.model_builder._ModelBuilder__recent_live_transfer_snapshots
        recent.update({root: snapshot(root, 7), child: snapshot(root, 7),
                       replacement: snapshot(root, 8), peer: snapshot(peer, 7)})
        stopped = self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots
        stopped[root] = snapshot(root, 7)

        with patch.object(self.model_builder, "_ModelBuilder__completion_snapshot_canonical_claims",
                          side_effect=AssertionError("Exact scoped completion must not count legacy claims")):
            self.model_builder.evict_recent_live_transfer_snapshots_for_completed_file_ids(
                {root}, retired_job_identities={root: (7, mirror)},
            )

        self.assertEqual({replacement, peer}, set(recent))
        self.assertIn(root, stopped)

    def test_completed_handoff_cleans_replacement_stop_and_zero_reset_snapshots(self):
        """Replacement and explicit reset boundaries retire the old PGET floor."""
        file_id = "active.bin"
        pget_type = LftpJobStatus.Type.PGET.value
        for label, local_size, current_job_id, current_state, stopped in (
                ("replacement", 40, 8, LftpJobStatus.State.RUNNING, False),
                ("queued_replacement", 40, 8, LftpJobStatus.State.QUEUED, False),
                ("stop", 40, 7, LftpJobStatus.State.RUNNING, True),
                ("zero_reset", 0, 7, LftpJobStatus.State.RUNNING, False),
        ):
            with self.subTest(label=label):
                self.model_builder.clear()
                remote = SystemFile(file_id, 100, False, mtime_ns=1)
                local = SystemFile(file_id, local_size, False, is_staging=True, mtime_ns=1)
                local.status_sidecar_ready = True
                current_status = LftpJobStatus(
                    current_job_id, LftpJobStatus.Type.PGET,
                    current_state, file_id, "",
                )
                if current_state != LftpJobStatus.State.QUEUED:
                    current_status.total_transfer_state = LftpJobStatus.TransferState(
                        local_size, 100, local_size, 10, 2,
                    )
                self.model_builder.set_remote_files([remote])
                self.model_builder.set_local_files([local])
                self.model_builder.set_lftp_statuses([current_status])
                if stopped:
                    self.model_builder.set_stopped_files({file_id})
                self.model_builder._ModelBuilder__recent_live_transfer_snapshots[file_id] = \
                    _RecentLiveTransferSnapshot(
                        file_id, 40, 40, 10, 2, 7, pget_type,
                    )

                self.model_builder.evict_recent_live_transfer_snapshots_for_completed_file_ids(
                    {file_id}, retired_job_identities={file_id: (7, pget_type)},
                )

                self.assertNotIn(
                    file_id, self.model_builder._ModelBuilder__recent_live_transfer_snapshots,
                )

    def test_completed_handoff_evicts_unique_legacy_root_alias_and_descendants(self):
        self.model_builder.clear()
        file_name = "release"
        completed_file_id = ModelFile.build_file_id(file_name, "movies")
        remote_root = SystemFile(file_name, 1000, True)
        remote_root.path_pair_id = "movies"
        remote_root.add_child(SystemFile("child", 1000, False))
        local_root = SystemFile(file_name, 740, True)
        local_root.path_pair_id = "movies"
        local_root.add_child(SystemFile("child", 740, False))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[file_name] = \
            _RecentLiveTransferSnapshot(file_name, 750, 75, 14, 123)
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[os.path.join(file_name, "child")] = \
            _RecentLiveTransferSnapshot(file_name, 750, 75, 14, 123)
        self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots[completed_file_id] = \
            _RecentLiveTransferSnapshot(file_name, 750, 75, None, None)

        self.model_builder.evict_recent_live_transfer_snapshots_for_completed_file_ids(
            {completed_file_id},
        )

        self.assertEqual({}, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)
        self.assertIn(
            completed_file_id,
            self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots,
        )

    def test_completed_handoff_evicts_child_only_unique_legacy_root_alias(self):
        self.model_builder.clear()
        file_name = "release"
        completed_file_id = ModelFile.build_file_id(file_name, "movies")
        remote_root = SystemFile(file_name, 1000, True)
        remote_root.path_pair_id = "movies"
        local_root = SystemFile(file_name, 740, True)
        local_root.path_pair_id = "movies"
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        child_file_id = os.path.join(file_name, "child")
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[child_file_id] = \
            _RecentLiveTransferSnapshot(file_name, 750, 75, 14, 123)

        self.model_builder.evict_recent_live_transfer_snapshots_for_completed_file_ids(
            {completed_file_id},
        )

        self.assertEqual({}, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)

    def test_completed_handoff_evicts_canonical_key_with_unique_legacy_root_alias(self):
        self.model_builder.clear()
        file_name = "release"
        completed_file_id = ModelFile.build_file_id(file_name, "movies")
        remote_file = SystemFile(file_name, 1000, False)
        remote_file.path_pair_id = "movies"
        local_file = SystemFile(file_name, 740, False)
        local_file.path_pair_id = "movies"
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[completed_file_id] = \
            _RecentLiveTransferSnapshot(file_name, 750, 75, 14, 123)

        self.model_builder.evict_recent_live_transfer_snapshots_for_completed_file_ids(
            {completed_file_id},
        )

        self.assertEqual({}, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)

    def test_completed_handoff_preserves_ambiguous_legacy_alias_for_other_path_pair(self):
        self.model_builder.clear()
        file_name = "release"
        movies_file_id = ModelFile.build_file_id(file_name, "movies")
        tv_file_id = ModelFile.build_file_id(file_name, "tv")
        remote_files = []
        local_files = []
        for path_pair_id in ("movies", "tv"):
            remote_file = SystemFile(file_name, 1000, False)
            remote_file.path_pair_id = path_pair_id
            remote_files.append(remote_file)
            local_file = SystemFile(file_name, 740, False)
            local_file.path_pair_id = path_pair_id
            local_files.append(local_file)
        self.model_builder.set_remote_files(remote_files)
        self.model_builder.set_local_files(local_files)
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[file_name] = \
            _RecentLiveTransferSnapshot(file_name, 750, 75, 14, 123)
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[movies_file_id] = \
            _RecentLiveTransferSnapshot(movies_file_id, 750, 75, 14, 123)
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[tv_file_id] = \
            _RecentLiveTransferSnapshot(tv_file_id, 800, 80, 16, 99)

        self.model_builder.evict_recent_live_transfer_snapshots_for_completed_file_ids(
            {movies_file_id},
        )

        self.assertIn(file_name, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)
        self.assertNotIn(movies_file_id, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)
        self.assertIn(tv_file_id, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)

    def test_completed_handoff_preserves_legacy_alias_with_multiple_path_pair_claimants(self):
        self.model_builder.clear()
        file_name = "release"
        movies_file_id = ModelFile.build_file_id(file_name, "movies")
        remote_files = []
        local_files = []
        for path_pair_id in ("movies", "tv"):
            remote_file = SystemFile(file_name, 1000, False)
            remote_file.path_pair_id = path_pair_id
            remote_files.append(remote_file)
            local_file = SystemFile(file_name, 740, False)
            local_file.path_pair_id = path_pair_id
            local_files.append(local_file)
        self.model_builder.set_remote_files(remote_files)
        self.model_builder.set_local_files(local_files)
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[file_name] = \
            _RecentLiveTransferSnapshot(file_name, 750, 75, 14, 123)

        self.model_builder.evict_recent_live_transfer_snapshots_for_completed_file_ids(
            {movies_file_id},
        )

        self.assertIn(file_name, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)

    def test_completed_handoff_preserves_live_legacy_alias_claimed_by_retained_stopped_pairs(self):
        self.model_builder.clear()
        file_name = "release"
        movies_file_id = ModelFile.build_file_id(file_name, "movies")
        tv_file_id = ModelFile.build_file_id(file_name, "tv")
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[file_name] = \
            _RecentLiveTransferSnapshot(file_name, 750, 75, 14, 123)
        self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots[movies_file_id] = \
            _RecentLiveTransferSnapshot(file_name, 750, 75, None, None)
        self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots[tv_file_id] = \
            _RecentLiveTransferSnapshot(file_name, 800, 80, None, None)
        self.model_builder.set_stopped_files({movies_file_id, tv_file_id})

        self.model_builder.evict_recent_live_transfer_snapshots_for_completed_file_ids(
            {movies_file_id},
        )

        self.assertIn(file_name, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)
        self.assertIn(
            movies_file_id,
            self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots,
        )
        self.assertIn(
            tv_file_id,
            self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots,
        )

    def test_bare_completion_preserves_live_alias_with_scoped_path_pair_claimants(self):
        self.model_builder.clear()
        file_name = "release"
        remote_files = []
        local_files = []
        for path_pair_id in ("movies", "tv"):
            remote_file = SystemFile(file_name, 1000, False)
            remote_file.path_pair_id = path_pair_id
            remote_files.append(remote_file)
            local_file = SystemFile(file_name, 740, False)
            local_file.path_pair_id = path_pair_id
            local_files.append(local_file)
        self.model_builder.set_remote_files(remote_files)
        self.model_builder.set_local_files(local_files)
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[file_name] = \
            _RecentLiveTransferSnapshot(file_name, 750, 75, 14, 123)

        self.model_builder.evict_recent_live_transfer_snapshots_for_completed_file_ids({file_name})

        self.assertIn(file_name, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)

    def test_bare_completion_evicts_singleton_unscoped_live_alias_and_descendants(self):
        self.model_builder.clear()
        file_name = "release"
        self.model_builder.set_remote_files([SystemFile(file_name, 1000, False)])
        self.model_builder.set_local_files([SystemFile(file_name, 740, False)])
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[file_name] = \
            _RecentLiveTransferSnapshot(file_name, 750, 75, 14, 123)
        child_file_id = os.path.join(file_name, "child")
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[child_file_id] = \
            _RecentLiveTransferSnapshot(file_name, 750, 75, 14, 123)

        self.model_builder.evict_recent_live_transfer_snapshots_for_completed_file_ids({file_name})

        self.assertEqual({}, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)

    def test_scoped_completion_preserves_live_alias_claimed_by_child_snapshot_canonical_root(self):
        self.model_builder.clear()
        file_name = "release"
        movies_file_id = ModelFile.build_file_id(file_name, "movies")
        tv_file_id = ModelFile.build_file_id(file_name, "tv")
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[file_name] = \
            _RecentLiveTransferSnapshot(file_name, 750, 75, 14, 123)
        child_file_id = os.path.join(file_name, "child")
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[child_file_id] = \
            _RecentLiveTransferSnapshot(tv_file_id, 800, 80, 16, 99)

        self.model_builder.evict_recent_live_transfer_snapshots_for_completed_file_ids({movies_file_id})

        self.assertIn(file_name, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)
        self.assertIn(child_file_id, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)

    def test_evict_recent_live_transfer_snapshots_missing_roots_preserves_stopped_and_evicts_non_stopped(self):
        self.model_builder.clear()
        stopped_local_file = SystemFile("a", 650, False)
        running_local_file = SystemFile("b", 400, False)
        self.model_builder.set_local_files([stopped_local_file, running_local_file])
        self.model_builder.set_stopped_files({"a"})
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots["a"] = _RecentLiveTransferSnapshot(
            root_file_id="a",
            size_local=650,
            percent_local=65,
            speed=None,
            eta=None
        )
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots["b"] = _RecentLiveTransferSnapshot(
            root_file_id="b",
            size_local=400,
            percent_local=40,
            speed=None,
            eta=None
        )

        self.model_builder.evict_recent_live_transfer_snapshots_missing_roots(set())

        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        file_b = model.get_file("b")
        self.assertEqual(ModelFile.State.DEFAULT, file_a.state)
        self.assertEqual(650, file_a.transferred_size)
        self.assertEqual(65, file_a.download_progress)
        self.assertEqual(ModelFile.State.DEFAULT, file_b.state)
        self.assertIsNone(file_b.transferred_size)
        self.assertIsNone(file_b.download_progress)
        self.assertIn("a", self.model_builder._ModelBuilder__recent_live_transfer_snapshots)
        self.assertNotIn("b", self.model_builder._ModelBuilder__recent_live_transfer_snapshots)

    def test_evict_recent_live_transfer_snapshots_missing_roots_alias_stopped_snapshot_is_removed_after_protection_clears(self):
        self.model_builder.clear()
        qualified_file_id = ModelFile.build_file_id("dup", "movies")
        local_file = SystemFile("dup", 650, False)
        local_file.path_pair_id = "movies"
        self.model_builder.set_local_files([local_file])
        self.model_builder.set_stopped_files({qualified_file_id})
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[qualified_file_id] = _RecentLiveTransferSnapshot(
            root_file_id="dup",
            size_local=650,
            percent_local=65,
            speed=None,
            eta=None
        )

        self.model_builder.evict_recent_live_transfer_snapshots_missing_roots(set())
        self.assertIn(qualified_file_id, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)

        self.model_builder.set_stopped_files(set())
        self.model_builder.evict_recent_live_transfer_snapshots_missing_roots(set())

        model = self.model_builder.build_model()
        file_dup = model.get_file(qualified_file_id)
        self.assertEqual(ModelFile.State.DEFAULT, file_dup.state)
        self.assertIsNone(file_dup.transferred_size)
        self.assertIsNone(file_dup.download_progress)
        self.assertNotIn(qualified_file_id, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)

    def test_build_stopped_directory_name_entry_suppresses_child_live_transfer_state(self):
        remote_root = SystemFile("dup", 1000, True)
        remote_root.path_pair_id = "movies"
        remote_root.path_pair_name = "Movies"
        remote_child = SystemFile("aa", 1000, False)
        remote_root.add_child(remote_child)

        local_root = SystemFile("dup", 650, True)
        local_root.path_pair_id = "movies"
        local_root.path_pair_name = "Movies"
        local_child = SystemFile("aa", 650, False)
        local_root.add_child(local_child)

        running_status = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "dup", "")
        running_status.path_pair_id = "movies"
        running_status.path_pair_name = "Movies"
        running_status.total_transfer_state = LftpJobStatus.TransferState(750, 1000, 75, 1000, 5)
        running_status.add_active_file_transfer_state("aa", LftpJobStatus.TransferState(750, 1000, 75, 1000, 5))

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_stopped_files({"dup"})
        self.model_builder.set_lftp_statuses([running_status])

        model = self.model_builder.build_model()
        root = model.get_file(ModelFile.build_file_id("dup", "movies"))
        child = root.get_children()[0]

        self.assertEqual(ModelFile.State.DEFAULT, root.state)
        self.assertEqual(ModelFile.State.DEFAULT, child.state)
        self.assertEqual(650, child.transferred_size)
        self.assertIsNone(child.download_progress)
        self.assertIsNone(child.downloading_speed)
        self.assertIsNone(child.eta)
        self.assertFalse(self.model_builder.has_changes())

    def test_build_stopped_directory_name_entry_suppresses_nested_descendant_live_transfer_state(self):
        remote_root = SystemFile("dup", 1000, True)
        remote_root.path_pair_id = "movies"
        remote_root.path_pair_name = "Movies"
        remote_child = SystemFile("aa", 1000, True)
        remote_root.add_child(remote_child)
        remote_grandchild = SystemFile("bb", 1000, False)
        remote_child.add_child(remote_grandchild)

        local_root = SystemFile("dup", 650, True)
        local_root.path_pair_id = "movies"
        local_root.path_pair_name = "Movies"
        local_child = SystemFile("aa", 650, True)
        local_root.add_child(local_child)
        local_grandchild = SystemFile("bb", 650, False)
        local_child.add_child(local_grandchild)

        running_status = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "dup", "")
        running_status.path_pair_id = "movies"
        running_status.path_pair_name = "Movies"
        running_status.total_transfer_state = LftpJobStatus.TransferState(750, 1000, 75, 1000, 5)
        running_status.add_active_file_transfer_state("aa/bb", LftpJobStatus.TransferState(750, 1000, 75, 1000, 5))

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_stopped_files({"dup"})
        self.model_builder.set_lftp_statuses([running_status])

        model = self.model_builder.build_model()
        root = model.get_file(ModelFile.build_file_id("dup", "movies"))
        child = root.get_children()[0]
        grandchild = child.get_children()[0]

        self.assertEqual(ModelFile.State.DEFAULT, root.state)
        self.assertEqual(ModelFile.State.DEFAULT, child.state)
        self.assertEqual(ModelFile.State.DEFAULT, grandchild.state)
        self.assertEqual(650, grandchild.transferred_size)
        self.assertIsNone(grandchild.download_progress)
        self.assertIsNone(grandchild.downloading_speed)
        self.assertIsNone(grandchild.eta)
        self.assertFalse(self.model_builder.has_changes())

    def test_build_stopped_descendant_file_id_suppresses_nested_descendant_live_transfer_state(self):
        remote_root = SystemFile("dup", 1000, True)
        remote_root.path_pair_id = "movies"
        remote_root.path_pair_name = "Movies"
        remote_child = SystemFile("aa", 1000, True)
        remote_root.add_child(remote_child)
        remote_grandchild = SystemFile("bb", 1000, False)
        remote_child.add_child(remote_grandchild)

        local_root = SystemFile("dup", 650, True)
        local_root.path_pair_id = "movies"
        local_root.path_pair_name = "Movies"
        local_child = SystemFile("aa", 650, True)
        local_root.add_child(local_child)
        local_grandchild = SystemFile("bb", 650, False)
        local_child.add_child(local_grandchild)

        running_status = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "dup", "")
        running_status.path_pair_id = "movies"
        running_status.path_pair_name = "Movies"
        running_status.total_transfer_state = LftpJobStatus.TransferState(750, 1000, 75, 1000, 5)
        running_status.add_active_file_transfer_state("aa/bb", LftpJobStatus.TransferState(750, 1000, 75, 1000, 5))

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_stopped_files({ModelFile.build_file_id(os.path.join("dup", "aa", "bb"), "movies")})
        self.model_builder.set_lftp_statuses([running_status])

        model = self.model_builder.build_model()
        root = model.get_file(ModelFile.build_file_id("dup", "movies"))
        child = root.get_children()[0]
        grandchild = child.get_children()[0]

        self.assertEqual(ModelFile.State.DOWNLOADING, root.state)
        self.assertEqual(ModelFile.State.DEFAULT, child.state)
        self.assertEqual(ModelFile.State.DEFAULT, grandchild.state)
        self.assertEqual(650, grandchild.transferred_size)
        self.assertIsNone(grandchild.download_progress)
        self.assertIsNone(grandchild.downloading_speed)
        self.assertIsNone(grandchild.eta)
        self.assertFalse(self.model_builder.has_changes())

    def test_build_unrelated_legacy_stopped_name_does_not_suppress_matching_grandchild(self):
        remote_root = SystemFile("dup", 1000, True)
        remote_root.path_pair_id = "movies"
        remote_root.path_pair_name = "Movies"
        remote_child = SystemFile("aa", 1000, True)
        remote_root.add_child(remote_child)
        remote_grandchild = SystemFile("bb", 1000, False)
        remote_child.add_child(remote_grandchild)

        local_root = SystemFile("dup", 650, True)
        local_root.path_pair_id = "movies"
        local_root.path_pair_name = "Movies"
        local_child = SystemFile("aa", 650, True)
        local_root.add_child(local_child)
        local_grandchild = SystemFile("bb", 650, False)
        local_child.add_child(local_grandchild)

        running_status = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "dup", "")
        running_status.path_pair_id = "movies"
        running_status.path_pair_name = "Movies"
        running_status.total_transfer_state = LftpJobStatus.TransferState(750, 1000, 75, 1000, 5)
        running_status.add_active_file_transfer_state("aa/bb", LftpJobStatus.TransferState(750, 1000, 75, 1000, 5))

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_stopped_files({"bb"})
        self.model_builder.set_lftp_statuses([running_status])

        model = self.model_builder.build_model()
        root = model.get_file(ModelFile.build_file_id("dup", "movies"))
        child = root.get_children()[0]
        grandchild = child.get_children()[0]

        self.assertEqual(ModelFile.State.DOWNLOADING, root.state)
        self.assertEqual(ModelFile.State.DEFAULT, child.state)
        self.assertEqual(ModelFile.State.DOWNLOADING, grandchild.state)
        self.assertEqual(750, grandchild.transferred_size)
        self.assertEqual(75, grandchild.download_progress)
        self.assertEqual(1000, grandchild.downloading_speed)
        self.assertEqual(5, grandchild.eta)
        self.assertFalse(self.model_builder.has_changes())

    def test_build_recent_live_transfer_descendant_snapshot_ignores_unrelated_legacy_stopped_name(self):
        remote_root = SystemFile("dup", 1000, True)
        remote_root.path_pair_id = "movies"
        remote_root.path_pair_name = "Movies"
        remote_child = SystemFile("aa", 1000, True)
        remote_root.add_child(remote_child)
        remote_grandchild = SystemFile("bb", 1000, False)
        remote_child.add_child(remote_grandchild)

        local_root = SystemFile("dup", 650, True)
        local_root.path_pair_id = "movies"
        local_root.path_pair_name = "Movies"
        local_child = SystemFile("aa", 650, True)
        local_root.add_child(local_child)
        local_grandchild = SystemFile("bb", 650, False)
        local_child.add_child(local_grandchild)

        running_status = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "dup", "")
        running_status.path_pair_id = "movies"
        running_status.path_pair_name = "Movies"
        running_status.total_transfer_state = LftpJobStatus.TransferState(750, 1000, 75, 1000, 5)
        running_status.add_active_file_transfer_state("aa/bb", LftpJobStatus.TransferState(750, 1000, 75, 1000, 5))

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_lftp_statuses([running_status])

        model = self.model_builder.build_model()
        root = model.get_file(ModelFile.build_file_id("dup", "movies"))
        grandchild = root.get_children()[0].get_children()[0]
        self.assertEqual(ModelFile.State.DOWNLOADING, grandchild.state)
        self.assertEqual(750, grandchild.transferred_size)
        self.assertEqual(75, grandchild.download_progress)
        self.assertFalse(self.model_builder.has_changes())

        self.model_builder.set_lftp_statuses([])
        self.model_builder.set_stopped_files({"bb"})

        model = self.model_builder.build_model()
        root = model.get_file(ModelFile.build_file_id("dup", "movies"))
        child = root.get_children()[0]
        grandchild = child.get_children()[0]
        self.assertEqual(ModelFile.State.DOWNLOADING, root.state)
        self.assertEqual(ModelFile.State.DEFAULT, child.state)
        self.assertEqual(ModelFile.State.DOWNLOADING, grandchild.state)
        self.assertEqual(750, grandchild.transferred_size)
        self.assertEqual(75, grandchild.download_progress)
        self.assertEqual(1000, grandchild.downloading_speed)
        self.assertEqual(5, grandchild.eta)
        self.assertFalse(self.model_builder.has_changes())

    def test_build_recent_live_transfer_snapshot_survives_until_local_catches_up(self):
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 1000, False)])
        self.model_builder.set_local_files([SystemFile("a", 650, False)])
        status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        status.total_transfer_state = LftpJobStatus.TransferState(750, 1000, 75, 1000, 5)
        self.model_builder.set_lftp_statuses([status])

        model = self.model_builder.build_model()
        self.assertEqual(750, model.get_file("a").transferred_size)

        self.model_builder.set_lftp_statuses([])
        model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DOWNLOADING, model.get_file("a").state)
        self.assertEqual(750, model.get_file("a").transferred_size)
        self.assertFalse(self.model_builder.has_changes())

        self.model_builder.set_local_files([SystemFile("a", 750, False)])
        model = self.model_builder.build_model()
        file_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DEFAULT, file_a.state)
        self.assertEqual(750, file_a.transferred_size)
        self.assertIsNone(file_a.download_progress)
        self.assertFalse(self.model_builder.has_changes())

    def test_retained_snapshot_keeps_production_shaped_idle_model_cached_until_local_catches_up(self):
        remote_files = [SystemFile("release-{:03}.mkv".format(index), 1000, False) for index in range(96)]
        local_files = [SystemFile("release-{:03}.mkv".format(index), 100, False) for index in range(96)]
        self.model_builder.set_remote_files(remote_files)
        self.model_builder.set_local_files(local_files)
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots["release-042.mkv"] = \
            _RecentLiveTransferSnapshot(
                root_file_id="release-042.mkv",
                size_local=750,
                percent_local=75,
                speed=1000,
                eta=5,
            )

        first_model = self.model_builder.build_model()

        self.assertEqual(ModelFile.State.DOWNLOADING, first_model.get_file("release-042.mkv").state)
        self.assertFalse(self.model_builder.has_changes())
        self.assertIs(first_model, self.model_builder.build_model())

        caught_up_local_files = [
            SystemFile(file.name, 750 if file.name == "release-042.mkv" else file.size, False)
            for file in local_files
        ]
        self.model_builder.set_local_files(caught_up_local_files)
        caught_up_model = self.model_builder.build_model()

        self.assertIsNot(first_model, caught_up_model)
        self.assertEqual(ModelFile.State.DEFAULT, caught_up_model.get_file("release-042.mkv").state)
        self.assertNotIn("release-042.mkv", self.model_builder._ModelBuilder__recent_live_transfer_snapshots)
        self.assertFalse(self.model_builder.has_changes())

    def test_build_recent_live_transfer_child_snapshot_is_suppressed_by_queued_root_state(self):
        remote_root = SystemFile("a", 1000, True)
        remote_child = SystemFile("aa", 1000, False)
        remote_root.add_child(remote_child)

        local_root = SystemFile("a", 650, True)
        local_child = SystemFile("aa", 650, False)
        local_root.add_child(local_child)

        running_status = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "a", "")
        running_status.total_transfer_state = LftpJobStatus.TransferState(750, 1000, 75, 1000, 5)
        running_status.add_active_file_transfer_state("aa", LftpJobStatus.TransferState(750, 1000, 75, 1000, 5))
        queued_status = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.QUEUED, "a", "")

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_lftp_statuses([running_status])
        self.model_builder.build_model()

        self.model_builder.set_lftp_statuses([queued_status])

        model = self.model_builder.build_model()
        root = model.get_file("a")
        child = root.get_children()[0]
        self.assertEqual(ModelFile.State.QUEUED, child.state)
        self.assertEqual(650, child.transferred_size)
        self.assertIsNone(child.download_progress)
        self.assertIsNone(child.downloading_speed)
        self.assertIsNone(child.eta)
        self.assertFalse(self.model_builder.has_changes())

        self.model_builder.set_lftp_statuses([])
        model = self.model_builder.build_model()
        root = model.get_file("a")
        child = root.get_children()[0]
        self.assertEqual(ModelFile.State.DEFAULT, root.state)
        self.assertEqual(650, root.transferred_size)
        self.assertIsNone(root.download_progress)
        self.assertIsNone(root.downloading_speed)
        self.assertIsNone(root.eta)
        self.assertEqual(ModelFile.State.DEFAULT, child.state)
        self.assertEqual(650, child.transferred_size)
        self.assertIsNone(child.download_progress)
        self.assertIsNone(child.downloading_speed)
        self.assertIsNone(child.eta)
        self.assertFalse(self.model_builder.has_changes())

    def test_build_active_overlay_falls_back_to_persistent_local_state_when_cleared(self):
        # The active overlay is transient; clearing it should expose the
        # persistent local snapshot again instead of keeping stale active data.
        self.model_builder.set_local_files([SystemFile("a", 42, False)])
        self.model_builder.set_active_files([SystemFile("a", 99, False)])
        s = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        s.total_transfer_state = LftpJobStatus.TransferState(12345, 1000, 0.25, None, None)
        self.model_builder.set_lftp_statuses([s])
        model = self.model_builder.build_model()
        self.assertEqual(99, model.get_file("a").local_size)

        # Clear the overlay and rebuild from persistent local state.
        self.model_builder.set_active_files([])
        s = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        s.total_transfer_state = LftpJobStatus.TransferState(12345, 1000, 0.25, None, None)
        self.model_builder.set_lftp_statuses([s])
        model = self.model_builder.build_model()
        self.assertEqual(42, model.get_file("a").local_size)

    def test_evict_active_file_ids_falls_back_to_persistent_local_state(self):
        self.model_builder.set_local_files([SystemFile("a", 42, False)])
        self.model_builder.set_active_files([SystemFile("a", 99, False)])
        model = self.model_builder.build_model()
        self.assertEqual(99, model.get_file("a").local_size)

        self.model_builder.evict_active_file_ids({"a"})
        model = self.model_builder.build_model()
        self.assertEqual(42, model.get_file("a").local_size)

    def test_build_running_state_merges_active_files_without_mutating_local_state(self):
        self.model_builder.set_remote_files([SystemFile("a", 1000, False)])
        self.model_builder.set_local_files([SystemFile("a", 42, False)])
        self.model_builder.set_active_files([SystemFile("a", 99, False)])

        model = self.model_builder.build_model()

        self.assertEqual(42, self.model_builder._ModelBuilder__local_files_by_pair[None]["a"].size)
        self.assertEqual(99, self.model_builder._ModelBuilder__active_files["a"].size)
        self.assertEqual(99, model.get_file("a").local_size)
        self.assertEqual(ModelFile.State.DEFAULT, model.get_file("a").state)

        self.model_builder.set_active_files([])
        self.assertTrue(self.model_builder.has_changes())

        model = self.model_builder.build_model()
        self.assertEqual(42, model.get_file("a").local_size)
        self.assertEqual(ModelFile.State.DEFAULT, model.get_file("a").state)

    def test_rebuild_on_cleared_active_files_rebuilds_cached_overlay(self):
        self.model_builder.set_remote_files([SystemFile("a", 1000, False)])
        self.model_builder.set_local_files([SystemFile("a", 42, False)])
        self.model_builder.set_active_files([SystemFile("a", 99, False)])

        model = self.model_builder.build_model()
        self.assertEqual(99, model.get_file("a").local_size)

        self.model_builder.set_active_files([])
        self.assertTrue(self.model_builder.has_changes())

        model = self.model_builder.build_model()
        self.assertEqual(42, model.get_file("a").local_size)
        self.assertEqual(ModelFile.State.DEFAULT, model.get_file("a").state)

    def test_build_downloading_speed(self):
        s = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        s.total_transfer_state = LftpJobStatus.TransferState(None, None, None, 1234, None)
        self.model_builder.set_lftp_statuses([s])
        model = self.model_builder.build_model()
        self.assertEqual(1234, model.get_file("a").downloading_speed)

        self.model_builder.clear()
        s = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        self.model_builder.set_lftp_statuses([s])
        model = self.model_builder.build_model()
        self.assertEqual(None, model.get_file("a").downloading_speed)

        self.model_builder.clear()
        self.model_builder.set_local_files([SystemFile("a", 42, False)])
        model = self.model_builder.build_model()
        self.assertEqual(None, model.get_file("a").downloading_speed)

        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 42, False)])
        model = self.model_builder.build_model()
        self.assertEqual(None, model.get_file("a").downloading_speed)

    def test_build_sets_is_stoppable_for_queued_and_resumable_downloads(self):
        self.model_builder.set_remote_files([SystemFile("queued", 100, False),
                                             SystemFile("downloading", 100, False)])
        queued_local = SystemFile("queued", 0, False, is_staging=True)
        downloading_local = SystemFile("downloading", 10, False, is_staging=True)
        downloading_local.status_sidecar_ready = True
        self.model_builder.set_local_files([
            queued_local,
            downloading_local,
        ])

        queued_status = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "queued", "")
        downloading_status = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "downloading", "")
        downloading_status.total_transfer_state = LftpJobStatus.TransferState(10, 100, 10, 100, 10)
        self.model_builder.set_lftp_statuses([queued_status, downloading_status])

        model = self.model_builder.build_model()
        self.assertTrue(model.get_file("queued").is_stoppable)
        self.assertTrue(model.get_file("downloading").is_stoppable)

        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("downloading", 100, False)])
        downloading_local = SystemFile("downloading", 10, False, is_staging=True)
        downloading_local.status_sidecar_ready = False
        self.model_builder.set_local_files([downloading_local])
        downloading_status = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "downloading", "")
        downloading_status.total_transfer_state = LftpJobStatus.TransferState(10, 100, 10, 100, 10)
        self.model_builder.set_lftp_statuses([downloading_status])

        model = self.model_builder.build_model()
        self.assertFalse(model.get_file("downloading").is_stoppable)

        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("downloading", 100, False)])
        get_local = SystemFile("downloading", 10, False, is_staging=True)
        get_local.status_sidecar_ready = False
        self.model_builder.set_local_files([get_local])
        get_status = LftpJobStatus(
            1, LftpJobStatus.Type.GET, LftpJobStatus.State.RUNNING, "downloading", "",
        )
        get_status.total_transfer_state = LftpJobStatus.TransferState(10, 100, 10, 100, 10)
        self.model_builder.set_lftp_statuses([get_status])

        model = self.model_builder.build_model()
        self.assertTrue(model.get_file("downloading").is_stoppable)

        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("downloading", 100, False)])
        downloading_local = SystemFile("downloading", 10, False)
        self.model_builder.set_local_files([downloading_local])

        model = self.model_builder.build_model()
        self.assertFalse(model.get_file("downloading").is_stoppable)

        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("downloading", 100, False)])
        downloading_local = SystemFile("downloading", 10, False)
        downloading_local.status_sidecar_ready = False
        self.model_builder.set_local_files([downloading_local])

        model = self.model_builder.build_model()
        self.assertFalse(model.get_file("downloading").is_stoppable)

    def test_build_eta(self):
        s = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        s.total_transfer_state = LftpJobStatus.TransferState(None, None, None, None, 4567)
        self.model_builder.set_lftp_statuses([s])
        model = self.model_builder.build_model()
        self.assertEqual(4567, model.get_file("a").eta)

        self.model_builder.clear()
        s = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        self.model_builder.set_lftp_statuses([s])
        model = self.model_builder.build_model()
        self.assertEqual(None, model.get_file("a").eta)

        self.model_builder.clear()
        self.model_builder.set_local_files([SystemFile("a", 42, False)])
        model = self.model_builder.build_model()
        self.assertEqual(None, model.get_file("a").eta)

        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 42, False)])
        model = self.model_builder.build_model()
        self.assertEqual(None, model.get_file("a").eta)

    def test_build_estimated_eta(self):
        s = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        s.total_transfer_state = LftpJobStatus.TransferState(None, None, None, 100, None)
        self.model_builder.set_lftp_statuses([s])
        self.model_builder.set_remote_files([SystemFile("a", 2000, False)])
        self.model_builder.set_local_files([SystemFile("a", 1000, False)])
        model = self.model_builder.build_model()
        self.assertEqual(10, model.get_file("a").eta)

        # round up
        self.model_builder.clear()
        s = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        s.total_transfer_state = LftpJobStatus.TransferState(None, None, None, 133, None)
        self.model_builder.set_lftp_statuses([s])
        self.model_builder.set_remote_files([SystemFile("a", 2000, False)])
        self.model_builder.set_local_files([SystemFile("a", 1000, False)])
        model = self.model_builder.build_model()
        self.assertEqual(8, model.get_file("a").eta)

        # round up
        self.model_builder.clear()
        s = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        s.total_transfer_state = LftpJobStatus.TransferState(None, None, None, 133, None)
        self.model_builder.set_lftp_statuses([s])
        self.model_builder.set_remote_files([SystemFile("a", 2000, False)])
        self.model_builder.set_local_files([SystemFile("a", 1999, False)])
        model = self.model_builder.build_model()
        self.assertEqual(1, model.get_file("a").eta)

        # zero downloading speed
        self.model_builder.clear()
        s = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        s.total_transfer_state = LftpJobStatus.TransferState(None, None, None, 0, None)
        self.model_builder.set_lftp_statuses([s])
        self.model_builder.set_remote_files([SystemFile("a", 2000, False)])
        self.model_builder.set_local_files([SystemFile("a", 1000, False)])
        model = self.model_builder.build_model()
        self.assertEqual(None, model.get_file("a").eta)

        # remote size unavailable
        self.model_builder.clear()
        s = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        s.total_transfer_state = LftpJobStatus.TransferState(None, None, None, 100, None)
        self.model_builder.set_lftp_statuses([s])
        self.model_builder.set_local_files([SystemFile("a", 1000, False)])
        model = self.model_builder.build_model()
        self.assertEqual(None, model.get_file("a").eta)

        # finished
        self.model_builder.clear()
        s = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        s.total_transfer_state = LftpJobStatus.TransferState(None, None, None, 200, None)
        self.model_builder.set_lftp_statuses([s])
        self.model_builder.set_remote_files([SystemFile("a", 2000, False)])
        self.model_builder.set_local_files([SystemFile("a", 2000, False)])
        model = self.model_builder.build_model()
        self.assertEqual(None, model.get_file("a").eta)

        # local size larger than remote
        self.model_builder.clear()
        s = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        s.total_transfer_state = LftpJobStatus.TransferState(None, None, None, 200, None)
        self.model_builder.set_lftp_statuses([s])
        self.model_builder.set_remote_files([SystemFile("a", 2000, False)])
        self.model_builder.set_local_files([SystemFile("a", 3000, False)])
        model = self.model_builder.build_model()
        self.assertEqual(None, model.get_file("a").eta)

    def test_build_children_names(self):
        model = self.__build_test_model_children_tree_1()
        self.assertEqual({"a", "b", "c", "d"}, model.get_file_names())
        m_a_ch = {m.name: m for m in model.get_file("a").get_children()}
        self.assertEqual({"aa", "ab"}, m_a_ch.keys())
        m_b_ch = {m.name: m for m in model.get_file("b").get_children()}
        self.assertEqual({"ba", "bb", "bc", "bd"}, m_b_ch.keys())
        m_ba_ch = {m.name: m for m in m_b_ch["ba"].get_children()}
        self.assertEqual({"baa"}, m_ba_ch.keys())
        m_baa_ch = {m.name: m for m in m_ba_ch["baa"].get_children()}
        self.assertEqual(0, len(m_baa_ch.keys()))
        m_bb_ch = {m.name: m for m in m_b_ch["bb"].get_children()}
        self.assertEqual({"bba"}, m_bb_ch.keys())
        m_bba_ch = {m.name: m for m in m_bb_ch["bba"].get_children()}
        self.assertEqual(0, len(m_bba_ch.keys()))
        m_bc_ch = {m.name: m for m in m_b_ch["bc"].get_children()}
        self.assertEqual({"bca"}, m_bc_ch.keys())
        m_bca_ch = {m.name: m for m in m_bc_ch["bca"].get_children()}
        self.assertEqual(0, len(m_bca_ch.keys()))
        m_c_ch = {m.name: m for m in model.get_file("c").get_children()}
        self.assertEqual(0, len(m_c_ch.keys()))
        m_d_ch = {m.name: m for m in model.get_file("d").get_children()}
        self.assertEqual({"da"}, m_d_ch.keys())
        m_da_ch = {m.name: m for m in m_d_ch["da"].get_children()}
        self.assertEqual(0, len(m_da_ch.keys()))

    def test_build_children_is_dir(self):
        model = self.__build_test_model_children_tree_1()
        m_a = model.get_file("a")
        self.assertEqual(True, m_a.is_dir)
        m_a_ch = {m.name: m for m in model.get_file("a").get_children()}
        m_aa = m_a_ch["aa"]
        self.assertEqual(False, m_aa.is_dir)
        m_ab = m_a_ch["ab"]
        self.assertEqual(False, m_ab.is_dir)
        m_b = model.get_file("b")
        self.assertEqual(True, m_b.is_dir)
        m_b_ch = {m.name: m for m in model.get_file("b").get_children()}
        m_ba = m_b_ch["ba"]
        self.assertEqual(True, m_ba.is_dir)
        m_baa = m_ba.get_children()[0]
        self.assertEqual(False, m_baa.is_dir)
        m_bb = m_b_ch["bb"]
        self.assertEqual(True, m_bb.is_dir)
        m_bba = m_bb.get_children()[0]
        self.assertEqual(False, m_bba.is_dir)
        m_bc = m_b_ch["bc"]
        self.assertEqual(True, m_bc.is_dir)
        m_bca = m_bc.get_children()[0]
        self.assertEqual(False, m_bca.is_dir)
        m_bd = m_b_ch["bd"]
        self.assertEqual(False, m_bd.is_dir)
        m_c = model.get_file("c")
        self.assertEqual(False, m_c.is_dir)
        m_d = model.get_file("d")
        self.assertEqual(True, m_d.is_dir)
        m_d_ch = {m.name: m for m in model.get_file("d").get_children()}
        m_da = m_d_ch["da"]
        self.assertEqual(False, m_da.is_dir)

    def test_build_children_mismatch_is_dir(self):
        """Mismatching is_dir in a child raises error"""
        r_a = SystemFile("a", 0, True)
        r_aa = SystemFile("aa", 0, True)
        r_a.add_child(r_aa)
        l_a = SystemFile("a", 0, True)
        l_aa = SystemFile("aa", 0, False)
        l_a.add_child(l_aa)
        self.model_builder.set_remote_files([r_a])
        self.model_builder.set_local_files([l_a])
        with self.assertRaises(ModelError) as context:
            self.model_builder.build_model()
        self.assertTrue(str(context.exception).startswith("Mismatch in is_dir between child"))

    def test_build_children_sizes(self):
        model = self.__build_test_model_children_tree_1()
        m_a = model.get_file("a")
        self.assertEqual((1024, 1024, 1024), (m_a.remote_size, m_a.local_size, m_a.transferred_size))
        m_a_ch = {m.name: m for m in model.get_file("a").get_children()}
        m_aa = m_a_ch["aa"]
        self.assertEqual((512, 512, 512), (m_aa.remote_size, m_aa.local_size, m_aa.transferred_size))
        m_ab = m_a_ch["ab"]
        self.assertEqual((512, 512, 512), (m_ab.remote_size, m_ab.local_size, m_ab.transferred_size))
        m_b = model.get_file("b")
        self.assertEqual((3090, 1611, 1611), (m_b.remote_size, m_b.local_size, m_b.transferred_size))
        m_b_ch = {m.name: m for m in model.get_file("b").get_children()}
        m_ba = m_b_ch["ba"]
        self.assertEqual((2048, 512, 512), (m_ba.remote_size, m_ba.local_size, m_ba.transferred_size))
        m_baa = m_ba.get_children()[0]
        self.assertEqual((2048, 512, 512), (m_baa.remote_size, m_baa.local_size, m_baa.transferred_size))
        m_bb = m_b_ch["bb"]
        self.assertEqual((42, None, None), (m_bb.remote_size, m_bb.local_size, m_bb.transferred_size))
        m_bba = m_bb.get_children()[0]
        self.assertEqual((42, None, None), (m_bba.remote_size, m_bba.local_size, m_bba.transferred_size))
        m_bc = m_b_ch["bc"]
        self.assertEqual((None, 99, None), (m_bc.remote_size, m_bc.local_size, m_bc.transferred_size))
        m_bca = m_bc.get_children()[0]
        self.assertEqual((None, 99, None), (m_bca.remote_size, m_bca.local_size, m_bca.transferred_size))
        m_bd = m_b_ch["bd"]
        self.assertEqual((1000, 1000, 1000), (m_bd.remote_size, m_bd.local_size, m_bd.transferred_size))
        m_c = model.get_file("c")
        self.assertEqual((1234, None, None), (m_c.remote_size, m_c.local_size, m_c.transferred_size))
        m_d = model.get_file("d")
        self.assertEqual((5678, None, None), (m_d.remote_size, m_d.local_size, m_d.transferred_size))
        m_d_ch = {m.name: m for m in model.get_file("d").get_children()}
        m_da = m_d_ch["da"]
        self.assertEqual((5678, None, None), (m_da.remote_size, m_da.local_size, m_da.transferred_size))

    def test_build_children_state_default(self):
        """File only exists remotely"""
        r_a = SystemFile("a", 300, True)
        r_aa = SystemFile("aa", 100, True)
        r_a.add_child(r_aa)
        r_aaa = SystemFile("aaa", 100, False)
        r_aa.add_child(r_aaa)
        r_ab = SystemFile("ab", 200, False)
        r_a.add_child(r_ab)

        self.model_builder.set_remote_files([r_a])
        model = self.model_builder.build_model()
        m_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DEFAULT, m_a.state)
        m_a_ch = {m.name: m for m in model.get_file("a").get_children()}
        m_aa = m_a_ch["aa"]
        self.assertEqual(ModelFile.State.DEFAULT, m_aa.state)
        m_aaa = m_aa.get_children()[0]
        self.assertEqual(ModelFile.State.DEFAULT, m_aaa.state)
        m_ab = m_a_ch["ab"]
        self.assertEqual(ModelFile.State.DEFAULT, m_ab.state)

    def test_build_children_state_default_partial(self):
        """File is partially downloaded"""
        r_a = SystemFile("a", 300, True)
        r_aa = SystemFile("aa", 100, True)
        r_a.add_child(r_aa)
        r_aaa = SystemFile("aaa", 100, False)
        r_aa.add_child(r_aaa)
        r_ab = SystemFile("ab", 200, False)
        r_a.add_child(r_ab)

        l_a = SystemFile("a", 150, True)
        l_aa = SystemFile("aa", 50, True)
        l_a.add_child(l_aa)
        l_aaa = SystemFile("aaa", 50, False)
        l_aa.add_child(l_aaa)
        l_ab = SystemFile("ab", 100, False)
        l_a.add_child(l_ab)

        self.model_builder.set_remote_files([r_a])
        self.model_builder.set_local_files([l_a])
        model = self.model_builder.build_model()
        m_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DEFAULT, m_a.state)
        m_a_ch = {m.name: m for m in model.get_file("a").get_children()}
        m_aa = m_a_ch["aa"]
        self.assertEqual(ModelFile.State.DEFAULT, m_aa.state)
        m_aaa = m_aa.get_children()[0]
        self.assertEqual(ModelFile.State.DEFAULT, m_aaa.state)
        m_ab = m_a_ch["ab"]
        self.assertEqual(ModelFile.State.DEFAULT, m_ab.state)

    def test_build_children_state_default_extra(self):
        """File only exists locally"""
        l_a = SystemFile("a", 150, True)
        l_aa = SystemFile("aa", 50, True)
        l_a.add_child(l_aa)
        l_aaa = SystemFile("aaa", 50, False)
        l_aa.add_child(l_aaa)
        l_ab = SystemFile("ab", 100, False)
        l_a.add_child(l_ab)

        self.model_builder.set_local_files([l_a])
        model = self.model_builder.build_model()
        m_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DEFAULT, m_a.state)
        m_a_ch = {m.name: m for m in model.get_file("a").get_children()}
        m_aa = m_a_ch["aa"]
        self.assertEqual(ModelFile.State.DEFAULT, m_aa.state)
        m_aaa = m_aa.get_children()[0]
        self.assertEqual(ModelFile.State.DEFAULT, m_aaa.state)
        m_ab = m_a_ch["ab"]
        self.assertEqual(ModelFile.State.DEFAULT, m_ab.state)

    def test_build_children_state_downloaded_full(self):
        r_a = SystemFile("a", 300, True)
        r_aa = SystemFile("aa", 100, True)
        r_a.add_child(r_aa)
        r_aaa = SystemFile("aaa", 100, False)
        r_aa.add_child(r_aaa)
        r_ab = SystemFile("ab", 200, False)
        r_a.add_child(r_ab)

        l_a = SystemFile("a", 300, True)
        l_aa = SystemFile("aa", 100, True)
        l_a.add_child(l_aa)
        l_aaa = SystemFile("aaa", 100, False)
        l_aa.add_child(l_aaa)
        l_ab = SystemFile("ab", 200, False)
        l_a.add_child(l_ab)

        self.model_builder.set_remote_files([r_a])
        self.model_builder.set_local_files([l_a])

        model = self.model_builder.build_model()
        m_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DOWNLOADED, m_a.state)
        m_a_ch = {m.name: m for m in model.get_file("a").get_children()}
        m_aa = m_a_ch["aa"]
        self.assertEqual(ModelFile.State.DEFAULT, m_aa.state)
        m_aaa = m_aa.get_children()[0]
        self.assertEqual(ModelFile.State.DOWNLOADED, m_aaa.state)
        m_ab = m_a_ch["ab"]
        self.assertEqual(ModelFile.State.DOWNLOADED, m_ab.state)

    def test_nested_child_persisted_completion_survives_active_sibling_rebuild(self):
        path_pair_id = "pair-a"
        remote_root = SystemFile("release", 20, True)
        remote_nested = SystemFile("nested", 10, True)
        remote_nested.add_child(SystemFile("finished.bin", 10, False))
        remote_root.add_child(remote_nested)
        remote_root.add_child(SystemFile("active.bin", 10, False))
        remote_root.path_pair_id = path_pair_id

        # The active staging view has retired the finished child after its
        # successful final move, while the sibling remains incomplete.
        local_root = SystemFile("release", 5, True, is_staging=True)
        local_root.add_child(SystemFile("active.bin", 5, False, is_staging=True))
        local_root.path_pair_id = path_pair_id
        finished_id = ModelFile.build_file_id(os.path.join("release", "nested", "finished.bin"), path_pair_id)

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_downloaded_files({finished_id})
        self.model_builder.set_downloaded_timestamps({finished_id: 1_786_400_000.0})
        self.model_builder.set_final_move_succeeded_files({finished_id})

        model = self.model_builder.build_model()
        release = model.get_file(ModelFile.build_file_id("release", path_pair_id))
        release_children = {child.name: child for child in release.get_children()}
        nested = release_children["nested"]
        finished = nested.get_children()[0]

        self.assertEqual(ModelFile.State.DEFAULT, release.state)
        self.assertEqual(ModelFile.State.DEFAULT, release_children["active.bin"].state)
        self.assertEqual(ModelFile.State.DOWNLOADED, finished.state)
        self.assertTrue(finished.final_move_succeeded)
        self.assertFalse(finished.complete_local_coverage)
        self.assertFalse(finished.local_present)
        self.assertTrue(finished.remote_present)
        self.assertEqual("downloaded", Controller._model_record_visible_state(finished))
        self.assertEqual(1_786_400_000.0, finished.downloaded_timestamp.timestamp())

        # A fresh builder receives the same ControllerPersist-owned overlays
        # after restart and must reconstruct the same child presentation.
        restarted_remote_root = SystemFile("release", 20, True)
        restarted_nested = SystemFile("nested", 10, True)
        restarted_nested.add_child(SystemFile("finished.bin", 10, False))
        restarted_remote_root.add_child(restarted_nested)
        restarted_remote_root.add_child(SystemFile("active.bin", 10, False))
        restarted_remote_root.path_pair_id = path_pair_id
        restarted_local_root = SystemFile("release", 5, True, is_staging=True)
        restarted_local_root.add_child(SystemFile("active.bin", 5, False, is_staging=True))
        restarted_local_root.path_pair_id = path_pair_id
        rebuilt = ModelBuilder()
        rebuilt.set_remote_files([restarted_remote_root])
        rebuilt.set_local_files([restarted_local_root])
        rebuilt.set_downloaded_files({finished_id})
        rebuilt.set_downloaded_timestamps({finished_id: 1_786_400_000.0})
        rebuilt.set_final_move_succeeded_files({finished_id})
        rebuilt_release = rebuilt.build_model().get_file(ModelFile.build_file_id("release", path_pair_id))
        rebuilt_nested = {child.name: child for child in rebuilt_release.get_children()}["nested"]
        rebuilt_finished = rebuilt_nested.get_children()[0]
        self.assertEqual(ModelFile.State.DOWNLOADED, rebuilt_finished.state)
        self.assertTrue(rebuilt_finished.final_move_succeeded)

    def test_new_remote_leaf_after_completed_root_keeps_root_queueable(self):
        path_pair_id = "pair-a"
        root_id = ModelFile.build_file_id("release", path_pair_id)
        old_leaf_id = ModelFile.build_file_id(os.path.join("release", "finished.bin"), path_pair_id)

        remote_root = SystemFile("release", 10, True)
        remote_root.add_child(SystemFile("finished.bin", 10, False))
        remote_root.path_pair_id = path_pair_id
        local_root = SystemFile("release", 10, True)
        local_root.add_child(SystemFile("finished.bin", 10, False))
        local_root.path_pair_id = path_pair_id
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_downloaded_files({root_id, old_leaf_id})
        self.model_builder.set_final_move_succeeded_files({root_id, old_leaf_id})

        completed = self.model_builder.build_model().get_file(root_id)
        self.assertEqual(ModelFile.State.DOWNLOADED, completed.state)
        self.assertTrue(completed.final_move_succeeded)

        # A later remote scan adds one leaf while the previous final files and
        # success markers remain. The actual builder should expose the new
        # incomplete root as retained progress, not preserve terminal state.
        updated_remote = SystemFile("release", 20, True)
        updated_remote.add_child(SystemFile("finished.bin", 10, False))
        updated_remote.add_child(SystemFile("new.bin", 10, False))
        updated_remote.path_pair_id = path_pair_id
        self.model_builder.set_remote_files([updated_remote])
        self.model_builder.set_local_files([local_root])

        rebuilt = self.model_builder.build_model()
        rebuilt_root = rebuilt.get_file(root_id)
        new_leaf_id = ModelFile.build_file_id(os.path.join("release", "new.bin"), path_pair_id)
        rebuilt_children = {child.file_id: child for child in rebuilt_root.get_children()}
        new_leaf = rebuilt_children[new_leaf_id]
        self.assertEqual(ModelFile.State.DEFAULT, rebuilt_root.state)
        self.assertFalse(rebuilt_root.complete_local_coverage)
        self.assertTrue(rebuilt_root.final_move_succeeded)
        self.assertEqual(10, rebuilt_root.transferred_size)
        self.assertEqual("stopped", Controller._model_record_visible_state(rebuilt_root))
        self.assertEqual(ModelFile.State.DEFAULT, new_leaf.state)
        self.assertFalse(new_leaf.local_present)

    def test_finalized_regular_child_status_precedence_clears_on_next_build(self):
        """A live child status must yield to persisted final state after it clears."""
        path_pair_id = "pair-a"
        remote_root = SystemFile("release", 10, True)
        remote_child = SystemFile("completed.bin", 10, False)
        remote_root.add_child(remote_child)
        remote_root.path_pair_id = path_pair_id

        # Both sides are already physical final files.  The persisted
        # identities model the completion/finalization handoff after staging
        # has been retired.
        local_root = SystemFile("release", 10, True)
        local_root.add_child(SystemFile("completed.bin", 10, False))
        local_root.path_pair_id = path_pair_id
        completed_path = os.path.join("release", "completed.bin")
        child_id = ModelFile.build_file_id(completed_path, path_pair_id)

        builder = ModelBuilder()
        builder.set_remote_files([remote_root])
        builder.set_local_files([local_root])
        builder.set_downloaded_files({child_id})
        builder.set_downloaded_timestamps({child_id: 1_786_400_000.0})
        builder.set_final_move_succeeded_files({child_id})

        running = LftpJobStatus(
            7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING,
            completed_path, "",
        )
        running.path_pair_id = path_pair_id
        running.total_transfer_state = LftpJobStatus.TransferState(6, 10, 60, 100, 1)
        builder.set_lftp_statuses([running])

        live_model = builder.build_model()
        root_id = ModelFile.build_file_id("release", path_pair_id)
        live_child = live_model.get_file(root_id).get_children()[0]
        self.assertEqual(ModelFile.State.DOWNLOADING, live_child.state)
        self.assertTrue(live_child.final_move_succeeded)
        self.assertEqual(1_786_400_000.0, live_child.downloaded_timestamp.timestamp())
        before_version = live_model.version

        # Clearing the status invalidates the builder cache.  The next build
        # must expose the physical final and persisted completion identity.
        builder.set_lftp_statuses([])
        candidate = builder.build_model()
        candidate_child = candidate.get_file(root_id).get_children()[0]
        self.assertEqual(ModelFile.State.DOWNLOADED, candidate_child.state)
        self.assertTrue(candidate_child.final_move_succeeded)
        self.assertEqual(1_786_400_000.0, candidate_child.downloaded_timestamp.timestamp())
        self.assertEqual(10, candidate_child.transferred_size)

        # Apply the built root through the existing model-adoption seam so the
        # lifecycle correction is also observed as a versioned publication.
        live_model.update_file(candidate.get_file(root_id))
        builder.adopt_applied_model(candidate, live_model)
        self.assertEqual(ModelFile.State.DOWNLOADED, live_model.get_file(root_id).get_children()[0].state)
        self.assertEqual(before_version + 1, live_model.version)
        self.assertFalse(builder.has_changes())

    def test_mixed_directory_recent_snapshot_survives_status_gap_with_partial_staging(self):
        self.__set_mixed_directory_sources()
        baseline = self.model_builder.build_model().get_file("sample-directory")
        self.assertEqual((0, 40), (baseline.transferred_size, baseline.remote_size))
        self.assertEqual((60, 100), (baseline.display_transferred_size, baseline.display_size_total))

        self.__set_mixed_directory_active_transfer()
        self.model_builder.set_lftp_statuses([self.__mixed_directory_status()])
        active = self.model_builder.build_model().get_file("sample-directory")
        self.assertEqual((10, 40), (active.transferred_size, active.remote_size))
        self.assertEqual((70, 100), (active.display_transferred_size, active.display_size_total))

        self.model_builder.set_lftp_statuses([])
        gap = self.model_builder.build_model().get_file("sample-directory")
        self.assertEqual((10, 40), (gap.transferred_size, gap.remote_size))
        self.assertEqual((70, 100), (gap.display_transferred_size, gap.display_size_total))
        active_root = self.model_builder._ModelBuilder__active_files["sample-directory"]
        staged_remote = next(child for child in active_root.iter_children() if child.name == "remote.bin")
        self.assertTrue(staged_remote.is_staging)
        self.assertEqual(10, staged_remote.size)

    def test_mixed_directory_stopped_snapshot_survives_status_loss_with_partial_staging(self):
        self.__set_mixed_directory_sources()
        self.__set_mixed_directory_active_transfer()
        self.model_builder.set_lftp_statuses([self.__mixed_directory_status()])
        self.model_builder.build_model()

        self.model_builder.set_stopped_files({"sample-directory"})
        stopped = self.model_builder.build_model().get_file("sample-directory")
        self.assertTrue(stopped.explicitly_stopped)
        self.assertEqual((10, 40), (stopped.transferred_size, stopped.remote_size))
        self.assertEqual((70, 100), (stopped.display_transferred_size, stopped.display_size_total))

        self.model_builder.set_lftp_statuses([])
        stopped_gap = self.model_builder.build_model().get_file("sample-directory")
        self.assertTrue(stopped_gap.explicitly_stopped)
        self.assertEqual((10, 40), (stopped_gap.transferred_size, stopped_gap.remote_size))
        self.assertEqual((70, 100), (stopped_gap.display_transferred_size, stopped_gap.display_size_total))
        self.assertIn(
            "sample-directory",
            self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots,
        )

    def test_current_staged_checkpoint_is_alternative_live_coverage_and_resets(self):
        from system.scanner import SystemScanner
        with tempfile.TemporaryDirectory() as directory:
            remote_path, local_path, stage_path = [os.path.join(directory, name)
                for name in ("remote", "local", "stage")]
            for root in (remote_path, local_path, stage_path):
                os.makedirs(os.path.join(root, "bundle"))
            Path(remote_path, "bundle", "partial.bin").write_bytes(b"p" * 40)
            Path(remote_path, "bundle", "complete.bin").write_bytes(b"c" * 60)
            Path(remote_path, "bundle", "missing.bin").write_bytes(b"m" * 20)
            Path(stage_path, "bundle", "complete.bin").write_bytes(b"c" * 60)
            partial = Path(stage_path, "bundle", "partial.bin.lftp")
            partial.write_bytes(b"p" * 40)
            sidecar = Path(str(partial) + ".lftp-pget-status")
            sidecar.write_text("size=40\n0.pos=10\n", encoding="utf-8")
            remote = SystemScanner(remote_path).scan_single("bundle")
            def scan():
                return LocalScanner(local_path, True, staging_path=stage_path).scan()[0]
            def status(counter):
                running = LftpJobStatus(9, LftpJobStatus.Type.MIRROR,
                    LftpJobStatus.State.RUNNING, "bundle", "")
                running.total_transfer_state = LftpJobStatus.TransferState(counter, remote.size, counter, 1, 0)
                running.add_active_file_transfer_state("partial.bin",
                    LftpJobStatus.TransferState(counter, 40, counter * 100 // 40, 1, 0))
                return running
            builder = ModelBuilder()
            builder.set_remote_files([remote])
            builder.set_local_files([scan()])
            builder.set_lftp_statuses([status(0)])
            root = builder.build_model().get_file("bundle")
            self.assertEqual((ModelFile.State.DOWNLOADING, 10), (root.state, root.transferred_size))
            for counter, expected in ((10, 10), (15, 15)):
                builder.set_lftp_statuses([status(counter)])
                overlay = builder.build_read_only_lftp_root_counter_overlays({"bundle"})
                self.assertIsNotNone(overlay)
                self.assertEqual(expected, overlay["bundle"].transferred_size)
                self.assertEqual(expected, builder.build_model().get_file("bundle").transferred_size)
            # A newer parsed zero resets current credit despite the old live snapshot.
            sidecar.write_text("size=40\n0.pos=0\n", encoding="utf-8")
            zero = scan()
            zero_leaf = next(child for child in zero.children if child.name == "partial.bin")
            self.assertTrue(zero_leaf.status_sidecar_ready)
            self.assertEqual(0, zero_leaf.size)
            builder.set_local_files([zero])
            builder.set_lftp_statuses([status(0)])
            self.assertEqual(0, builder.build_model().get_file("bundle").transferred_size)
            sidecar.unlink()
            absent = scan()
            self.assertFalse(next(child for child in absent.children if child.name == "partial.bin").status_sidecar_ready)
            builder.set_local_files([absent])
            builder.set_lftp_statuses([status(0)])
            self.assertEqual(0, builder.build_model().get_file("bundle").transferred_size)
            for map_text in ("malformed", "size=40\n0.pos=10\n"):
                sidecar.write_text(map_text, encoding="utf-8")
                source = scan()
                if map_text == "malformed":
                    self.assertFalse(next(child for child in source.children if child.name == "partial.bin").status_sidecar_ready)
                else:
                    source.has_staging_collision = True
                builder.set_local_files([source])
                builder.set_lftp_statuses([status(0)])
                self.assertEqual(0, builder.build_model().get_file("bundle").transferred_size)
            # A full parsed map is coverage, never final placement or completion.
            partial.write_bytes(b"p" * 10)
            sidecar.write_text("size=40\n0.pos=40\n", encoding="utf-8")
            source = scan()
            self.assertEqual(10, partial.stat().st_size)
            self.assertEqual(40, next(child for child in source.children if child.name == "partial.bin").size)
            builder.set_local_files([source])
            builder.set_lftp_statuses([status(0)])
            root = builder.build_model().get_file("bundle")
            leaf = next(child for child in root.iter_children() if child.name == "partial.bin")
            self.assertEqual((40, ModelFile.State.DOWNLOADING), (root.transferred_size, root.state))
            self.assertEqual(ModelFile.State.DOWNLOADING, leaf.state)
            self.assertFalse(root.complete_local_coverage)
            self.assertFalse(root.final_move_succeeded)
            self.assertEqual(0, ModelBuilder._ModelBuilder__staged_remote_leaf_bytes(
                remote.children[0], SystemFile(remote.children[0].name, 10, True, is_staging=True)))

    def test_mixed_directory_zero_reset_clears_stopped_floor_before_new_lifecycle(self):
        self.__set_mixed_directory_sources()
        self.__set_mixed_directory_active_transfer()
        self.model_builder.set_lftp_statuses([self.__mixed_directory_status()])
        self.model_builder.build_model()
        self.model_builder.set_stopped_files({"sample-directory"})
        self.model_builder.set_lftp_statuses([])
        stopped = self.model_builder.build_model().get_file("sample-directory")
        self.assertEqual(10, stopped.transferred_size)
        self.assertIn(
            "sample-directory",
            self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots,
        )

        self.model_builder.set_stopped_files(set())
        self.model_builder.set_active_files([])
        self.model_builder.set_local_files([SystemFile("sample-directory", 0, True)])
        queued_status = LftpJobStatus(
            1, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.QUEUED,
            "sample-directory", "",
        )
        self.model_builder.set_lftp_statuses([queued_status])
        queued = self.model_builder.build_model().get_file("sample-directory")
        self.assertEqual(ModelFile.State.QUEUED, queued.state)
        self.assertEqual(0, queued.transferred_size)
        self.assertNotIn(
            "sample-directory",
            self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots,
        )

        running_status = self.__mixed_directory_status(0, job_id=2)
        self.model_builder.set_lftp_statuses([running_status])
        running = self.model_builder.build_model().get_file("sample-directory")
        self.assertEqual(ModelFile.State.DOWNLOADING, running.state)
        self.assertEqual((0, 40), (running.transferred_size, running.remote_size))

    def test_mixed_directory_remote_leaf_completion_evicts_snapshots(self):
        self.__set_mixed_directory_sources()
        self.__set_mixed_directory_active_transfer()
        self.model_builder.set_lftp_statuses([self.__mixed_directory_status()])
        self.model_builder.build_model()
        self.model_builder.set_stopped_files({"sample-directory"})
        self.model_builder.build_model()

        self.model_builder.set_active_files([])
        complete_root = SystemFile("sample-directory", 100, True)
        complete_root.add_child(SystemFile("local.bin", 60, False))
        complete_root.add_child(SystemFile("remote.bin", 40, False))
        self.model_builder.set_local_files([complete_root])
        self.model_builder.set_lftp_statuses([])

        completed = self.model_builder.build_model().get_file("sample-directory")
        self.assertEqual((40, 40), (completed.transferred_size, completed.remote_size))
        self.assertEqual((100, 100), (completed.display_transferred_size, completed.display_size_total))
        self.assertNotIn("sample-directory", self.model_builder._ModelBuilder__recent_live_transfer_snapshots)
        self.assertNotIn("sample-directory", self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)

    def test_stopped_restart_reconstructs_mixed_progress_from_staging_scan(self):
        self.model_builder.clear()
        self.__set_mixed_directory_sources()
        self.__set_mixed_directory_staging_scan()
        self.model_builder.set_stopped_files({"sample-directory"})
        self.assertEqual({}, self.model_builder._ModelBuilder__active_files)

        restarted = self.model_builder.build_model().get_file("sample-directory")
        self.assertTrue(restarted.explicitly_stopped)
        self.assertEqual((10, 40), (restarted.transferred_size, restarted.remote_size))
        self.assertEqual((70, 100), (restarted.display_transferred_size, restarted.display_size_total))
        self.assertIsNone(restarted.downloading_speed)
        self.assertIsNone(restarted.eta)
        self.assertEqual({}, self.model_builder._ModelBuilder__recent_live_transfer_snapshots)
        self.assertEqual({}, self.model_builder._ModelBuilder__retained_stopped_transfer_snapshots)

        active_root = SystemFile("sample-directory", 10, True, is_staging=True)
        active_root.add_child(SystemFile("remote.bin", 10, False, is_staging=True))
        self.model_builder.set_active_files([active_root])
        self.__set_mixed_directory_staging_scan()
        self.model_builder.build_model()
        self.model_builder.set_active_files([])
        self.__set_mixed_directory_sources()
        without_staging = self.model_builder.build_model().get_file("sample-directory")
        self.assertEqual((0, 40), (without_staging.transferred_size, without_staging.remote_size))
        self.assertEqual((60, 100), (without_staging.display_transferred_size, without_staging.display_size_total))

        zero_active_root = SystemFile("sample-directory", 0, True, is_staging=True)
        self.model_builder.set_active_files([zero_active_root])
        self.__set_mixed_directory_sources()
        after_zero = self.model_builder.build_model().get_file("sample-directory")
        self.assertEqual((0, 40), (after_zero.transferred_size, after_zero.remote_size))
        self.assertEqual((60, 100), (after_zero.display_transferred_size, after_zero.display_size_total))

    def test_stopped_restart_ignores_unmatched_staging_leaf(self):
        self.model_builder.clear()
        self.__set_mixed_directory_sources()
        self.__set_mixed_directory_staging_scan(child_name="unmatched.bin")
        self.model_builder.set_stopped_files({"sample-directory"})

        restarted = self.model_builder.build_model().get_file("sample-directory")
        self.assertEqual((0, 40), (restarted.transferred_size, restarted.remote_size))
        self.assertEqual((60, 100), (restarted.display_transferred_size, restarted.display_size_total))

    def test_stopped_restart_ignores_unready_preallocated_staging_leaf(self):
        self.model_builder.clear()
        self.__set_mixed_directory_sources()
        self.__set_mixed_directory_staging_scan(sidecar_ready=False)
        self.model_builder.set_stopped_files({"sample-directory"})

        restarted = self.model_builder.build_model().get_file("sample-directory")
        self.assertEqual((0, 40), (restarted.transferred_size, restarted.remote_size))
        self.assertEqual((60, 100), (restarted.display_transferred_size, restarted.display_size_total))

    def test_stopped_restart_merges_verified_final_and_staging_delta_once(self):
        self.model_builder.clear()
        remote_root = SystemFile("sample-directory", 140, True)
        remote_final = SystemFile("final.bin", 100, False, mtime_ns=2_000_000_000)
        remote_delta = SystemFile("delta.bin", 40, False, mtime_ns=3_000_000_000)
        remote_root.add_child(remote_final)
        remote_root.add_child(remote_delta)
        local_root = SystemFile("sample-directory", 110, True)
        local_root.add_child(SystemFile("final.bin", 100, False, mtime_ns=2_000_000_000))
        staged_delta = SystemFile(
            "delta.bin", 10, False, is_staging=True, mtime_ns=3_000_000_000,
        )
        staged_delta.status_sidecar_ready = True
        local_root.add_child(staged_delta)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_stopped_files({"sample-directory"})

        restarted = self.model_builder.build_model().get_file("sample-directory")
        self.assertEqual((110, 140), (restarted.transferred_size, restarted.remote_size))

    def test_stopped_restart_isolates_staging_progress_by_path_pair(self):
        self.model_builder.clear()
        remote_a = SystemFile("sample-directory", 40, True)
        remote_a.path_pair_id = "pair-a"
        remote_a.add_child(SystemFile("remote.bin", 40, False))
        remote_a.children[0].path_pair_id = "pair-a"
        remote_b = SystemFile("sample-directory", 40, True)
        remote_b.path_pair_id = "pair-b"
        remote_b.add_child(SystemFile("remote.bin", 40, False))
        remote_b.children[0].path_pair_id = "pair-b"
        local_a = SystemFile("sample-directory", 70, True)
        local_a.path_pair_id = "pair-a"
        local_a.add_child(SystemFile("local.bin", 60, False))
        local_a.children[0].path_pair_id = "pair-a"
        staged_remote_a = SystemFile("remote.bin", 10, False, is_staging=True)
        staged_remote_a.status_sidecar_ready = True
        local_a.add_child(staged_remote_a)
        local_a.children[1].path_pair_id = "pair-a"
        local_b = SystemFile("sample-directory", 60, True)
        local_b.path_pair_id = "pair-b"
        local_b.add_child(SystemFile("local.bin", 60, False))
        local_b.children[0].path_pair_id = "pair-b"
        self.model_builder.set_remote_files([remote_a, remote_b])
        self.model_builder.set_local_files([local_a, local_b])
        self.model_builder.set_stopped_files({
            ModelFile.build_file_id("sample-directory", "pair-a"),
            ModelFile.build_file_id("sample-directory", "pair-b"),
        })

        model = self.model_builder.build_model()
        result_a = model.get_file(ModelFile.build_file_id("sample-directory", "pair-a"))
        result_b = model.get_file(ModelFile.build_file_id("sample-directory", "pair-b"))
        self.assertEqual((10, 40), (result_a.transferred_size, result_a.remote_size))
        self.assertEqual((0, 40), (result_b.transferred_size, result_b.remote_size))

    def test_empty_active_directory_does_not_replace_known_final_in_published_model(self):
        pair_id = "pair-a"
        file_id = ModelFile.build_file_id("release", pair_id)
        epoch = 1_700_000_000_000_000_000
        for case in ("known_final", "absent_final", "unknown_local", "explicit_stop", "running_zero",
                     "zero_byte_stage_leaf"):
            with self.subTest(case=case):
                builder = ModelBuilder()
                remote = SystemFile("release", 36, True, mtime_ns=epoch + 2_000_000_000)
                remote.add_child(SystemFile("payload", 36, False, mtime_ns=epoch))
                final = SystemFile("release", 77, True, mtime_ns=epoch)
                final.add_child(SystemFile("old", 77, False, mtime_ns=epoch))
                active = SystemFile("release", 0, True, mtime_ns=epoch)
                if case == "zero_byte_stage_leaf":
                    active.add_child(SystemFile("payload", 0, False, mtime_ns=epoch))
                for root in (remote, final, active):
                    root.path_pair_id = pair_id
                builder.set_remote_files([remote])
                builder.set_local_files([] if case == "absent_final" else [final])
                builder.set_active_files([active])
                if case == "unknown_local":
                    builder.set_unknown_local_path_pair_ids({pair_id})
                if case == "explicit_stop":
                    builder.set_stopped_files({file_id})
                if case == "running_zero":
                    status = LftpJobStatus(7, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING,
                                           "release", "")
                    status.path_pair_id = pair_id
                    status.total_transfer_state = LftpJobStatus.TransferState(0, 36, 0, None, None)
                    builder.set_lftp_statuses([status])

                model = builder.build_model()
                row = model.published_file(file_id)
                self.assertEqual(77 if case == "known_final" else 0, row.local_size)
                self.assertFalse(row.complete_local_coverage)
                self.assertFalse(row.final_move_pending)
                self.assertEqual(case == "explicit_stop", row.explicitly_stopped)
                self.assertIs(active, builder._ModelBuilder__build_effective_local_files()[file_id])

    def test_counterless_mirror_retains_current_final_over_empty_active_stage(self):
        pair_id = "pair-a"
        file_id = ModelFile.build_file_id("release", pair_id)
        epoch = 1_700_000_000_000_000_000
        retained_size, remaining = 9_728, 32_768
        remote_size = retained_size + remaining
        for case in ("known_final", "excluded_final", "changed_excluded_final", "changed_remote", "wrong_exclusion",
                     "deleted_final", "unknown_local", "explicit_stop", "reported_zero", "nonempty_stage"):
            with self.subTest(case=case):
                builder = ModelBuilder()
                remote = SystemFile("release", remote_size, True, mtime_ns=epoch + 2_000_000_000)
                final = SystemFile("release", retained_size, True, mtime_ns=epoch)
                active = SystemFile("release", 0, True, is_staging=True, mtime_ns=epoch)
                for root in (remote, final, active):
                    root.path_pair_id = pair_id
                remote.add_child(SystemFile("retained.bin", retained_size, False, mtime_ns=epoch))
                remote.add_child(SystemFile("active.bin", remaining, False, mtime_ns=epoch))
                final.add_child(SystemFile(
                    "retained.bin", retained_size, False,
                    mtime_ns=epoch - 1_000_000_000 if case == "changed_excluded_final" else epoch,
                ))
                if case == "nonempty_stage":
                    active.add_child(SystemFile("active.bin", 0, False, is_staging=True, mtime_ns=epoch))

                exclusions = {
                    "excluded_final": frozenset({r"^retained\.bin$"}),
                    "changed_excluded_final": frozenset({r"^retained\.bin$"}),
                    "changed_remote": frozenset({r"^retained\.bin$"}),
                    "wrong_exclusion": frozenset({r"^active\.bin$"}),
                }.get(case, frozenset())
                status = LftpJobStatus(7, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING,
                                       "release", "", mirror_exclusion_patterns=exclusions)
                status.path_pair_id = pair_id
                builder.set_remote_files([remote])
                builder.set_local_files([final])
                builder.set_lftp_statuses([status])
                before = builder.build_model().published_file(file_id)
                self.assertEqual((retained_size, retained_size), (before.local_size, before.transferred_size))

                if case == "deleted_final":
                    builder.set_local_files([])
                if case == "changed_remote":
                    replacement = remote.copy([
                        SystemFile("retained.bin", retained_size, False, mtime_ns=epoch + 2_000_000_000),
                        SystemFile("active.bin", remaining, False, mtime_ns=epoch),
                    ])
                    builder.set_remote_files([replacement])
                if case == "unknown_local":
                    builder.set_unknown_local_path_pair_ids({pair_id})
                if case == "explicit_stop":
                    builder.set_stopped_files({file_id})
                if case == "reported_zero":
                    status.total_transfer_state = LftpJobStatus.TransferState(0, remote_size, 0, None, None)
                    builder.set_lftp_statuses([status])
                builder.set_active_files([active])
                expected = retained_size if case in {"known_final", "excluded_final"} else 0
                partial = builder.build_active_transfer_roots({file_id}).model.published_file(file_id)
                full = builder.build_model().published_file(file_id)
                self.assertEqual(expected, partial.local_size)
                self.assertEqual(expected, full.local_size)
                self.assertFalse(partial.complete_local_coverage or full.complete_local_coverage)
                if case in {"known_final", "excluded_final", "changed_excluded_final", "changed_remote",
                            "wrong_exclusion"}:
                    self.assertEqual(ModelFile.State.DOWNLOADING, partial.state)
                    self.assertEqual(expected, partial.transferred_size)
                    self.assertEqual(expected, full.transferred_size)
                elif case == "reported_zero":
                    self.assertEqual((0, 0), (partial.transferred_size, full.transferred_size))

    def test_running_mirror_keeps_verified_excluded_final_credit(self):
        pair_id = "pair-a"
        file_id = ModelFile.build_file_id("release", pair_id)
        epoch = 1_700_000_000_000_000_000
        cases = (
            ("final_only", 0, 0, "^final$", False, False, False, 60),
            ("initial_zero_exact", 0, 100, "^final$", False, False, False, 60),
            ("initial_zero_rounded", 0, 101, "^final$", False, False, False, 60),
            ("initial_small_rounded", 10, 101, "^final$", False, False, False, 60),
            ("initial_zero_changed", 0, 101, "^final$", True, False, False, 0),
            ("initial_zero_overlap", 0, 101, "^final$", False, False, True, 0),
            ("initial_zero_unknown", 0, 101, "^final$", False, False, False, 0),
            ("active_only", 10, 40, "^final$", False, False, False, 70),
            ("merged_split", 10, 40, "^final$", False, False, False, 70),
            ("whole_root", 70, 100, "^final$", False, False, False, 70),
            ("whole_root_split", 70, 100, "^final$", False, False, False, 70),
            ("reported_full_subset", 40, 40, "^final$", False, False, False, 100),
            ("changed_final_identity", 10, 40, "^final$", True, False, False, 10),
            ("changed_final_size", 10, 40, "^final$", False, False, False, 10),
            ("scanned_collision", 10, 40, "^final$", False, True, False, 10),
            ("active_overlap", 10, 40, "^final$", False, False, True, 10),
            ("unproven_exclusion", 10, 40, "^.*$", False, False, False, 10),
            ("glob", 10, 40, "^final$", False, False, False, 10),
            ("unknown_local", 10, 40, "^final$", False, False, False, 10),
            ("refresh_after_queue", 10, 40, "^final$", False, False, False, 70),
            ("other_status_pair", 10, 40, "^final$", False, False, False, 0),
        )
        for case, raw, selected, pattern, changed, collision, overlap, expected in cases:
            with self.subTest(case=case):
                builder = ModelBuilder()
                remote = SystemFile("release", 100, True, mtime_ns=epoch + 2_000_000_000)
                remote.add_child(SystemFile("final", 60, False, mtime_ns=epoch + 123))
                remote.add_child(SystemFile("delta", 40, False, mtime_ns=epoch))
                split = case in {"merged_split", "whole_root_split"}
                scanned = SystemFile("release", 210 if split else 200, True, mtime_ns=epoch)
                final = SystemFile("final", 59 if case == "changed_final_size" else 60, False,
                                   mtime_ns=epoch - 1_000_000_000 if changed else epoch)
                final.has_staging_collision = collision
                scanned.add_child(final)
                scanned.add_child(SystemFile("other", 140, False))
                if split:
                    scanned.add_child(SystemFile("delta", 10, False, is_staging=True, mtime_ns=epoch))
                for root in (remote, scanned):
                    root.path_pair_id = pair_id
                builder.set_remote_files([remote])
                builder.set_local_files([scanned])
                if case == "refresh_after_queue":
                    self.assertEqual(("final",), builder.get_trusted_final_leaf_paths(file_id))
                if case in {"unknown_local", "initial_zero_unknown", "refresh_after_queue"}:
                    builder.set_unknown_local_path_pair_ids({pair_id})
                if case != "final_only":
                    active = SystemFile("release", 70 if overlap else 10, True, is_staging=True)
                    active.path_pair_id = pair_id
                    active.add_child(SystemFile("delta", 10, False, is_staging=True, mtime_ns=epoch))
                    if overlap:
                        active.add_child(SystemFile("final", 60, False, is_staging=True, mtime_ns=epoch))
                    builder.set_active_files([active])
                if case in {"final_only", "active_only"}:
                    effective = builder._ModelBuilder__build_effective_local_files()[file_id]
                    self.assertIs(effective, scanned if case == "final_only" else active)

                option = "--exclude-glob" if case == "glob" else "--exclude"
                listing = (
                    "[0] queue (sftp://user:@localhost)\n"
                    "sftp://user:@localhost/remote\n"
                    "Queue is running.\n"
                    f"[7] mirror -c {option} {pattern} /remote/release /local/ "
                    f"-- {raw}/{selected} ({raw * 100 // selected if selected else 0}%)\n"
                )
                status, = LftpJobStatusParser().parse(listing)
                status.path_pair_id = "other-pair" if case == "other_status_pair" else pair_id
                builder.set_lftp_statuses([status])
                row = builder.build_model().get_file(file_id)
                self.assertEqual((expected, 100), (row.transferred_size, row.remote_size))
                self.assertEqual((140 + expected, 240), (row.display_transferred_size,
                                                         row.display_size_total))
                self.assertEqual((raw, selected), tuple(status.total_transfer_state[:2]))
                if case.startswith("initial_"):
                    update, = LftpJobStatusParser().parse(listing)
                    update.path_pair_id = pair_id
                    update.total_transfer_state = update.total_transfer_state._replace(speed=500)
                    builder.set_lftp_statuses([update])
                    overlay = builder.build_read_only_lftp_root_counter_overlays({file_id})
                    self.assertIsNotNone(overlay)
                    self.assertEqual(expected, overlay[file_id].transferred_size)
                snapshots = builder._ModelBuilder__recent_live_transfer_snapshots
                if case == "other_status_pair":
                    self.assertNotEqual(ModelFile.State.DOWNLOADING, row.state)
                    self.assertNotIn(file_id, snapshots)
                    continue
                self.assertEqual(raw, snapshots[file_id].subset_size_local)
                self.assertEqual(ModelFile.State.DOWNLOADING, row.state)
                self.assertFalse(row.complete_local_coverage)
                if case == "merged_split":
                    builder.set_unknown_local_path_pair_ids({pair_id})
                    row = builder.build_model().get_file(file_id)
                    self.assertEqual((70, 210), (row.transferred_size, row.display_transferred_size))
                    self.assertFalse(row.complete_local_coverage)

                    replacement = SystemFile("release", 220, True, mtime_ns=epoch)
                    replacement.path_pair_id = pair_id
                    replacement.add_child(SystemFile("final", 60, False, mtime_ns=epoch))
                    replacement.add_child(SystemFile("other", 160, False))
                    progressive = builder.build_progressive_roots(
                        [replacement], [remote], {pair_id},
                    ).get_file(file_id)
                    self.assertEqual(70, progressive.transferred_size)
                    self.assertFalse(progressive.complete_local_coverage)
                    builder.set_local_files([replacement])
                    row = builder.build_model().get_file(file_id)
                    self.assertEqual((70, 230), (row.transferred_size, row.display_transferred_size))
                    self.assertFalse(row.complete_local_coverage)

                    changed = SystemFile("release", 220, True, mtime_ns=epoch)
                    changed.path_pair_id = pair_id
                    changed.add_child(SystemFile("final", 60, False, mtime_ns=epoch - 1_000_000_000))
                    changed.add_child(SystemFile("other", 160, False))
                    builder.set_local_files([changed])
                    row = builder.build_model().get_file(file_id)
                    self.assertEqual(10, row.transferred_size)
                if case == "active_only":
                    next_status, = LftpJobStatusParser().parse(
                        "[0] queue (sftp://user:@localhost)\n"
                        "sftp://user:@localhost/remote\n"
                        "Queue is running.\n"
                        "[7] mirror -c --exclude ^final$ /remote/release /local/ -- 15/40 (37%)\n"
                    )
                    next_status.path_pair_id = pair_id
                    builder.set_lftp_statuses([next_status])
                    overlay = builder.build_read_only_lftp_root_counter_overlays({file_id})
                    self.assertIsNotNone(overlay)
                    self.assertEqual(75, overlay[file_id].transferred_size)
                    row = builder.build_model().get_file(file_id)
                    self.assertEqual((75, 215), (row.transferred_size, row.display_transferred_size))

                    counterless, = LftpJobStatusParser().parse(
                        "[0] queue (sftp://user:@localhost)\n"
                        "sftp://user:@localhost/remote\n"
                        "Queue is running.\n"
                        "[7] mirror -c --exclude ^final$ /remote/release /local/\n"
                    )
                    counterless.path_pair_id = pair_id
                    builder.set_lftp_statuses([counterless])
                    self.assertEqual((None, None), tuple(counterless.total_transfer_state[:2]))
                    row = builder.build_model().get_file(file_id)
                    self.assertEqual((75, 215), (row.transferred_size, row.display_transferred_size))

                    for raw, selected, expected_bytes in ((18, 140, 60), (0, 40, 60)):
                        report, = LftpJobStatusParser().parse(
                            "[0] queue (sftp://user:@localhost)\n"
                            "sftp://user:@localhost/remote\n"
                            "Queue is running.\n"
                            "[7] mirror -c --exclude ^final$ /remote/release /local/ "
                            f"-- {raw}/{selected} ({raw * 100 // selected}%)\n"
                        )
                        report.path_pair_id = pair_id
                        builder.set_lftp_statuses([report])
                        overlay = builder.build_read_only_lftp_root_counter_overlays({file_id})
                        self.assertIsNotNone(overlay)
                        row = builder.build_model().get_file(file_id)
                        self.assertEqual(expected_bytes, overlay[file_id].transferred_size)
                        self.assertEqual(expected_bytes, row.transferred_size)
                        self.assertEqual(100, row.remote_size)
                        self.assertEqual((raw, selected), tuple(report.total_transfer_state[:2]))

    def test_local_only_union_progress_caps_display_even_if_raw_counter_rounds_high(self):
        remote = SystemFile("release", 100, True)
        remote.add_child(SystemFile("delta", 100, False))
        scanned = SystemFile("release", 140, True)
        scanned.add_child(SystemFile("other", 140, False))
        status = LftpJobStatus(7, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "release", "")
        status.total_transfer_state = LftpJobStatus.TransferState(105, None, 100, 1, None)
        self.model_builder.set_remote_files([remote])
        self.model_builder.set_local_files([scanned])
        self.model_builder.set_lftp_statuses([status])
        row = self.model_builder.build_model().get_file("release")
        self.assertEqual((240, 240), (row.display_transferred_size, row.display_size_total))
        self.assertEqual(105, row.transferred_size)
        self.assertEqual(105, status.total_transfer_state.size_local)
        self.assertEqual(ModelFile.State.DOWNLOADING, row.state)

    def test_local_only_union_progress_counts_disjoint_bytes_once(self):
        remote_root = SystemFile("sample-directory", 40, True)
        remote_root.add_child(SystemFile("remote.bin", 40, False))
        local_root = SystemFile("sample-directory", 60, True)
        local_root.add_child(SystemFile("local.bin", 60, False))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

        model_file = self.model_builder.build_model().get_file("sample-directory")
        self.assertEqual((0, 40), (model_file.transferred_size, model_file.remote_size))
        self.assertEqual((60, 100), (model_file.display_transferred_size, model_file.display_size_total))

        status = LftpJobStatus(
            1, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "sample-directory", "",
        )
        status.total_transfer_state = LftpJobStatus.TransferState(10, 40, 25, 1, 30)
        self.model_builder.set_lftp_statuses([status])
        model_file = self.model_builder.build_model().get_file("sample-directory")
        self.assertEqual((10, 40), (model_file.transferred_size, model_file.remote_size))
        self.assertEqual((70, 100), (model_file.display_transferred_size, model_file.display_size_total))
        self.assertEqual(25, model_file.download_progress)

        completed_local_root = SystemFile("sample-directory", 100, True)
        completed_local_root.add_child(SystemFile("local.bin", 60, False))
        completed_local_root.add_child(SystemFile("remote.bin", 40, False))
        self.model_builder.set_lftp_statuses([])
        self.model_builder.set_local_files([completed_local_root])
        model_file = self.model_builder.build_model().get_file("sample-directory")
        self.assertEqual((40, 40), (model_file.transferred_size, model_file.remote_size))
        self.assertEqual((100, 100), (model_file.display_transferred_size, model_file.display_size_total))

        same_remote = SystemFile("same.bin", 100, False)
        same_local = SystemFile("same.bin", 25, False)
        self.model_builder.set_remote_files([same_remote])
        self.model_builder.set_local_files([same_local])
        model_file = self.model_builder.build_model().get_file("same.bin")
        self.assertEqual((25, 100), (model_file.transferred_size, model_file.remote_size))

    def test_display_union_excludes_empty_and_zero_byte_remote_metadata(self):
        remote_root = SystemFile("sample-directory", 0, True)
        local_root = SystemFile("sample-directory", 60, True)
        local_root.add_child(SystemFile("local.bin", 60, False))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        model_file = self.model_builder.build_model().get_file("sample-directory")
        self.assertIsNone(model_file.display_size_total)
        self.assertIsNone(model_file.display_transferred_size)

    def test_display_union_excludes_only_local_publication_temporary_bytes(self):
        with tempfile.TemporaryDirectory() as directory:
            local = Path(directory, "local", "bundle")
            remote = Path(directory, "remote", "bundle")
            local.mkdir(parents=True)
            remote.mkdir(parents=True)
            (remote / "download.bin").write_bytes(b"d" * 40)
            (local / "history.bin").write_bytes(b"h" * 60)
            (local / ".seedsync-publish-not-private").write_bytes(b"u" * 7)
            staged = Path(directory, "staged.bin")
            staged.write_bytes(b"s" * 33)
            scratch_path, cleanup_dir = placement_publication.copy_to_publish_temporary(
                str(staged), str(local),
            )
            scratch = Path(scratch_path)
            self.assertIsNone(cleanup_dir)
            self.assertRegex(scratch.name, r"^\.seedsync-publish-[a-z0-9_]{8}$")
            self.assertEqual(staged.read_bytes(), scratch.read_bytes())

            private_dir = Path(tempfile.mkdtemp(
                prefix=".seedsync-publish-", suffix=".lftp-pget-status", dir=local,
            ))
            (private_dir / "payload").write_bytes(b"p" * 23)
            scanned_local = LocalScanner(str(local.parent), False).scan()[0]
            local_leaves = {child.name: child.size for child in scanned_local.iter_children()}
            self.assertNotIn(private_dir.name, local_leaves)
            self.assertEqual(33, local_leaves[scratch.name])

            def build():
                scanned_remote = SystemScanner(str(remote.parent)).scan_single("bundle")
                self.model_builder.set_remote_files([scanned_remote])
                self.model_builder.set_local_files([scanned_local])
                return self.model_builder.build_model().get_file("bundle")

            status = LftpJobStatus(1, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "bundle", "")
            status.total_transfer_state = LftpJobStatus.TransferState(10, 40, 25, 1, 30)
            self.model_builder.set_lftp_statuses([status])
            active = build()
            self.assertEqual((40, 10), (active.remote_size, active.transferred_size))
            self.assertEqual(ModelFile.State.DOWNLOADING, active.state)
            self.assertEqual((107, 77), (active.display_size_total, active.display_transferred_size))

            self.model_builder.set_lftp_statuses([])
            idle = build()
            scratch_leaf = next(child for child in idle.iter_children() if child.name == scratch.name)
            self.assertTrue(scratch_leaf.local_present)
            self.assertFalse(scratch_leaf.remote_present)
            self.assertEqual(33, scratch_leaf.local_size)

            (remote / scratch.name).write_bytes(staged.read_bytes())
            matched = build()
            scratch_leaf = next(child for child in matched.iter_children() if child.name == scratch.name)
            self.assertTrue(scratch_leaf.remote_present)
            self.assertTrue(scratch_leaf.local_present)
            self.assertEqual((33, 33), (scratch_leaf.remote_size, scratch_leaf.local_size))
            self.assertEqual((73, 33), (matched.remote_size, matched.transferred_size))
            self.assertEqual((140, 100), (matched.display_size_total, matched.display_transferred_size))
            self.assertEqual(staged.read_bytes(), scratch.read_bytes())

    def test_display_union_counts_local_only_bytes_beside_zero_byte_remote_leaf(self):
        remote_root = SystemFile("sample-directory", 0, True)
        remote_leaf = SystemFile("remote.bin", 0, False)
        remote_root.add_child(remote_leaf)
        local_root = SystemFile("sample-directory", 60, True)
        local_root.add_child(SystemFile("local.bin", 60, False))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

        model_file = self.model_builder.build_model().get_file("sample-directory")
        remote_model_leaf = next(child for child in model_file.get_children() if child.name == "remote.bin")
        self.assertTrue(remote_model_leaf.remote_present)
        self.assertTrue(remote_model_leaf.remote_has_transferable_content)
        self.assertEqual((0, 0), (model_file.remote_size, model_file.transferred_size))
        self.assertEqual((60, 60), (model_file.display_size_total, model_file.display_transferred_size))

    def test_nested_visible_directory_receives_authoritative_local_only_union(self):
        remote_root = SystemFile("sample-directory", 40, True)
        remote_nested = SystemFile("nested", 40, True)
        remote_nested.add_child(SystemFile("remote.bin", 40, False))
        remote_root.add_child(remote_nested)
        local_root = SystemFile("sample-directory", 100, True)
        local_nested = SystemFile("nested", 100, True)
        local_nested.add_child(SystemFile("remote.bin", 40, False))
        local_nested.add_child(SystemFile("local.bin", 60, False))
        local_root.add_child(local_nested)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        root = self.model_builder.build_model().get_file("sample-directory")
        nested = root.get_children()[0]
        self.assertEqual((100, 100), (nested.display_size_total, nested.display_transferred_size))

    def test_display_union_excludes_collision_marked_local_only_branch(self):
        remote_root = SystemFile("sample-directory", 40, True)
        remote_root.add_child(SystemFile("remote.bin", 40, False))
        local_root = SystemFile("sample-directory", 100, True)
        local_root.add_child(SystemFile("remote.bin", 40, False))
        collision = SystemFile("local.bin", 60, False)
        collision.has_staging_collision = True
        local_root.add_child(collision)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        model_file = self.model_builder.build_model().get_file("sample-directory")
        self.assertIsNone(model_file.display_size_total)

    def test_display_union_excludes_unmatched_staging_only_extra(self):
        remote_root = SystemFile("sample-directory", 40, True)
        remote_root.add_child(SystemFile("remote.bin", 40, False))
        local_root = SystemFile("sample-directory", 100, True)
        local_root.add_child(SystemFile("remote.bin", 40, False))
        local_root.add_child(SystemFile("staging.bin", 60, False, is_staging=True))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        model_file = self.model_builder.build_model().get_file("sample-directory")
        self.assertIsNone(model_file.display_size_total)

    def test_build_children_state_downloaded_full_extra(self):
        """Fully downloaded but with an extra local-only file"""
        r_a = SystemFile("a", 300, True)
        r_aa = SystemFile("aa", 100, True)
        r_a.add_child(r_aa)
        r_aaa = SystemFile("aaa", 100, False)
        r_aa.add_child(r_aaa)
        r_ab = SystemFile("ab", 200, False)
        r_a.add_child(r_ab)

        l_a = SystemFile("a", 400, True)
        l_aa = SystemFile("aa", 100, True)
        l_a.add_child(l_aa)
        l_aaa = SystemFile("aaa", 100, False)
        l_aa.add_child(l_aaa)
        l_ab = SystemFile("ab", 200, False)
        l_a.add_child(l_ab)
        l_ac = SystemFile("ac", 100, True)  # local only
        l_a.add_child(l_ac)
        l_aca = SystemFile("aca", 100, False)  # local only
        l_ac.add_child(l_aca)

        self.model_builder.set_remote_files([r_a])
        self.model_builder.set_local_files([l_a])

        model = self.model_builder.build_model()
        m_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DOWNLOADED, m_a.state)
        m_a_ch = {m.name: m for m in model.get_file("a").get_children()}
        m_aa = m_a_ch["aa"]
        self.assertEqual(ModelFile.State.DEFAULT, m_aa.state)
        m_aaa = m_aa.get_children()[0]
        self.assertEqual(ModelFile.State.DOWNLOADED, m_aaa.state)
        m_ab = m_a_ch["ab"]
        self.assertEqual(ModelFile.State.DOWNLOADED, m_ab.state)
        l_ac = SystemFile("ac", 100, True)  # local only
        l_a.add_child(l_ac)
        l_aca = SystemFile("aca", 100, False)  # local only
        l_ac.add_child(l_aca)

    def test_build_children_state_downloaded_partial(self):
        r_a = SystemFile("a", 300, True)
        r_aa = SystemFile("aa", 100, True)
        r_a.add_child(r_aa)
        r_aaa = SystemFile("aaa", 100, False)
        r_aa.add_child(r_aaa)
        r_ab = SystemFile("ab", 200, False)
        r_a.add_child(r_ab)

        l_a = SystemFile("a", 250, True)
        l_aa = SystemFile("aa", 50, True)
        l_a.add_child(l_aa)
        l_aaa = SystemFile("aaa", 50, False)
        l_aa.add_child(l_aaa)
        l_ab = SystemFile("ab", 200, False)
        l_a.add_child(l_ab)

        self.model_builder.set_remote_files([r_a])
        self.model_builder.set_local_files([l_a])

        model = self.model_builder.build_model()
        m_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DEFAULT, m_a.state)
        m_a_ch = {m.name: m for m in model.get_file("a").get_children()}
        m_aa = m_a_ch["aa"]
        self.assertEqual(ModelFile.State.DEFAULT, m_aa.state)
        m_aaa = m_aa.get_children()[0]
        self.assertEqual(ModelFile.State.DEFAULT, m_aaa.state)
        m_ab = m_a_ch["ab"]
        self.assertEqual(ModelFile.State.DOWNLOADED, m_ab.state)

    def test_build_children_state_downloaded_partial_extra(self):
        """Partially downloaded but with an extra local-only file"""
        r_a = SystemFile("a", 300, True)
        r_aa = SystemFile("aa", 100, True)
        r_a.add_child(r_aa)
        r_aaa = SystemFile("aaa", 100, False)
        r_aa.add_child(r_aaa)
        r_ab = SystemFile("ab", 200, False)
        r_a.add_child(r_ab)

        l_a = SystemFile("a", 350, True)
        l_aa = SystemFile("aa", 50, True)
        l_a.add_child(l_aa)
        l_aaa = SystemFile("aaa", 50, False)
        l_aa.add_child(l_aaa)
        l_ab = SystemFile("ab", 200, False)
        l_a.add_child(l_ab)
        l_ac = SystemFile("ac", 100, True)  # local only
        l_a.add_child(l_ac)
        l_aca = SystemFile("aca", 100, False)  # local only
        l_ac.add_child(l_aca)

        self.model_builder.set_remote_files([r_a])
        self.model_builder.set_local_files([l_a])

        model = self.model_builder.build_model()
        m_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DEFAULT, m_a.state)
        m_a_ch = {m.name: m for m in model.get_file("a").get_children()}
        m_aa = m_a_ch["aa"]
        self.assertEqual(ModelFile.State.DEFAULT, m_aa.state)
        m_aaa = m_aa.get_children()[0]
        self.assertEqual(ModelFile.State.DEFAULT, m_aaa.state)
        m_ab = m_a_ch["ab"]
        self.assertEqual(ModelFile.State.DOWNLOADED, m_ab.state)
        m_ac = m_a_ch["ac"]
        self.assertEqual(ModelFile.State.DEFAULT, m_ac.state)
        m_aca = m_ac.get_children()[0]
        self.assertEqual(ModelFile.State.DEFAULT, m_aca.state)

    def test_build_children_state_default_remote_dir_without_remote_leaf_files(self):
        """Remote directories without remote files should not be marked downloaded"""
        r_a = SystemFile("a", 0, True)
        r_aa = SystemFile("aa", 0, True)
        r_a.add_child(r_aa)

        l_a = SystemFile("a", 100, True)
        l_aa = SystemFile("aa", 100, True)
        l_a.add_child(l_aa)
        l_aaa = SystemFile("aaa", 100, False)  # local only leaf
        l_aa.add_child(l_aaa)

        self.model_builder.set_remote_files([r_a])
        self.model_builder.set_local_files([l_a])

        model = self.model_builder.build_model()
        m_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DEFAULT, m_a.state)
        m_aa = m_a.get_children()[0]
        self.assertEqual(ModelFile.State.DEFAULT, m_aa.state)
        m_aaa = m_aa.get_children()[0]
        self.assertEqual(ModelFile.State.DEFAULT, m_aaa.state)

    def test_build_children_state_queued(self):
        r_a = SystemFile("a", 0, True)
        r_aa = SystemFile("aa", 0, True)
        r_a.add_child(r_aa)
        r_aaa = SystemFile("aaa", 0, False)
        r_aa.add_child(r_aaa)
        r_ab = SystemFile("ab", 0, False)
        r_a.add_child(r_ab)
        s_a = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.QUEUED, "a", "")
        self.model_builder.set_remote_files([r_a])
        self.model_builder.set_lftp_statuses([s_a])

        model = self.model_builder.build_model()
        m_a = model.get_file("a")
        self.assertEqual(ModelFile.State.QUEUED, m_a.state)
        m_a_ch = {m.name: m for m in model.get_file("a").get_children()}
        m_aa = m_a_ch["aa"]
        self.assertEqual(ModelFile.State.DEFAULT, m_aa.state)
        m_aaa = m_aa.get_children()[0]
        self.assertEqual(ModelFile.State.QUEUED, m_aaa.state)
        m_ab = m_a_ch["ab"]
        self.assertEqual(ModelFile.State.QUEUED, m_ab.state)

    def test_build_children_state_downloading_1(self):
        # Child files are active
        r_a = SystemFile("a", 0, True)
        r_aa = SystemFile("aa", 0, True)
        r_a.add_child(r_aa)
        r_aaa = SystemFile("aaa", 0, False)
        r_aa.add_child(r_aaa)
        r_ab = SystemFile("ab", 0, False)
        r_a.add_child(r_ab)
        s_a = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "a", "")
        s_a.add_active_file_transfer_state("aa/aaa", LftpJobStatus.TransferState(None, None, None, None, None))
        s_a.add_active_file_transfer_state("ab", LftpJobStatus.TransferState(None, None, None, None, None))
        self.model_builder.set_remote_files([r_a])
        self.model_builder.set_lftp_statuses([s_a])

        model = self.model_builder.build_model()
        m_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DOWNLOADING, m_a.state)
        m_a_ch = {m.name: m for m in model.get_file("a").get_children()}
        m_aa = m_a_ch["aa"]
        self.assertEqual(ModelFile.State.DEFAULT, m_aa.state)
        m_aaa = m_aa.get_children()[0]
        self.assertEqual(ModelFile.State.DOWNLOADING, m_aaa.state)
        m_ab = m_a_ch["ab"]
        self.assertEqual(ModelFile.State.DOWNLOADING, m_ab.state)

    def test_build_children_state_downloading_2(self):
        # Child files are finished
        r_a = SystemFile("a", 150, True)
        r_aa = SystemFile("aa", 100, True)
        r_a.add_child(r_aa)
        r_aaa = SystemFile("aaa", 100, False)
        r_aa.add_child(r_aaa)
        r_ab = SystemFile("ab", 50, False)
        r_a.add_child(r_ab)

        s_a = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "a", "")
        self.model_builder.set_remote_files([r_a])
        self.model_builder.set_local_files([r_a])
        self.model_builder.set_lftp_statuses([s_a])

        model = self.model_builder.build_model()
        m_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DOWNLOADED, m_a.state)
        m_a_ch = {m.name: m for m in model.get_file("a").get_children()}
        m_aa = m_a_ch["aa"]
        self.assertEqual(ModelFile.State.DEFAULT, m_aa.state)
        m_aaa = m_aa.get_children()[0]
        self.assertEqual(ModelFile.State.DOWNLOADED, m_aaa.state)
        m_ab = m_a_ch["ab"]
        self.assertEqual(ModelFile.State.DOWNLOADED, m_ab.state)

    def test_build_children_state_downloading_3(self):
        # Child files are queued
        r_a = SystemFile("a", 0, True)
        r_aa = SystemFile("aa", 0, True)
        r_a.add_child(r_aa)
        r_aaa = SystemFile("aaa", 0, False)
        r_aa.add_child(r_aaa)
        r_ab = SystemFile("ab", 0, False)
        r_a.add_child(r_ab)
        s_a = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "a", "")
        self.model_builder.set_remote_files([r_a])
        self.model_builder.set_lftp_statuses([s_a])

        model = self.model_builder.build_model()
        m_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DOWNLOADING, m_a.state)
        m_a_ch = {m.name: m for m in model.get_file("a").get_children()}
        m_aa = m_a_ch["aa"]
        self.assertEqual(ModelFile.State.DEFAULT, m_aa.state)
        m_aaa = m_aa.get_children()[0]
        self.assertEqual(ModelFile.State.QUEUED, m_aaa.state)
        m_ab = m_a_ch["ab"]
        self.assertEqual(ModelFile.State.QUEUED, m_ab.state)

    def test_build_children_state_downloading_4(self):
        # Child files are only present in local
        r_a = SystemFile("a", 0, True)
        r_aa = SystemFile("aa", 0, True)
        r_a.add_child(r_aa)
        l_a = SystemFile("a", 0, True)
        l_aa = SystemFile("aa", 0, True)
        l_a.add_child(l_aa)
        l_aaa = SystemFile("aaa", 0, False)
        l_aa.add_child(l_aaa)
        l_ab = SystemFile("ab", 0, False)
        l_a.add_child(l_ab)
        s_a = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "a", "")
        self.model_builder.set_remote_files([r_a])
        self.model_builder.set_local_files([l_a])
        self.model_builder.set_lftp_statuses([s_a])

        model = self.model_builder.build_model()
        m_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DOWNLOADED, m_a.state)
        m_a_ch = {m.name: m for m in model.get_file("a").get_children()}
        m_aa = m_a_ch["aa"]
        self.assertEqual(ModelFile.State.DEFAULT, m_aa.state)
        m_aaa = m_aa.get_children()[0]
        self.assertEqual(ModelFile.State.DEFAULT, m_aaa.state)
        m_ab = m_a_ch["ab"]
        self.assertEqual(ModelFile.State.DEFAULT, m_ab.state)

    def test_build_children_state_all(self):
        model = self.__build_test_model_children_tree_1()
        m_a = model.get_file("a")
        self.assertEqual(ModelFile.State.DOWNLOADED, m_a.state)
        m_a_ch = {m.name: m for m in model.get_file("a").get_children()}
        m_aa = m_a_ch["aa"]
        self.assertEqual(ModelFile.State.DOWNLOADED, m_aa.state)
        m_ab = m_a_ch["ab"]
        self.assertEqual(ModelFile.State.DOWNLOADED, m_ab.state)
        m_b = model.get_file("b")
        self.assertEqual(ModelFile.State.DOWNLOADING, m_b.state)
        m_b_ch = {m.name: m for m in model.get_file("b").get_children()}
        m_ba = m_b_ch["ba"]
        self.assertEqual(ModelFile.State.DEFAULT, m_ba.state)
        m_baa = m_ba.get_children()[0]
        self.assertEqual(ModelFile.State.DOWNLOADING, m_baa.state)
        m_bb = m_b_ch["bb"]
        self.assertEqual(ModelFile.State.DEFAULT, m_bb.state)
        m_bba = m_bb.get_children()[0]
        self.assertEqual(ModelFile.State.QUEUED, m_bba.state)
        m_bc = m_b_ch["bc"]
        self.assertEqual(ModelFile.State.DEFAULT, m_bc.state)
        m_bca = m_bc.get_children()[0]
        self.assertEqual(ModelFile.State.DEFAULT, m_bca.state)
        m_bd = m_b_ch["bd"]
        self.assertEqual(ModelFile.State.DOWNLOADED, m_bd.state)
        m_c = model.get_file("c")
        self.assertEqual(ModelFile.State.QUEUED, m_c.state)
        m_d = model.get_file("d")
        self.assertEqual(ModelFile.State.QUEUED, m_d.state)
        m_d_ch = {m.name: m for m in model.get_file("d").get_children()}
        m_da = m_d_ch["da"]
        self.assertEqual(ModelFile.State.QUEUED, m_da.state)

    def test_build_children_downloading_speed(self):
        model = self.__build_test_model_children_tree_1()
        m_a = model.get_file("a")
        self.assertEqual(None, m_a.downloading_speed)
        m_a_ch = {m.name: m for m in model.get_file("a").get_children()}
        m_aa = m_a_ch["aa"]
        self.assertEqual(None, m_aa.downloading_speed)
        m_ab = m_a_ch["ab"]
        self.assertEqual(None, m_ab.downloading_speed)
        m_b = model.get_file("b")
        self.assertEqual(10, m_b.downloading_speed)
        m_b_ch = {m.name: m for m in model.get_file("b").get_children()}
        m_ba = m_b_ch["ba"]
        self.assertEqual(None, m_ba.downloading_speed)
        m_baa = m_ba.get_children()[0]
        self.assertEqual(5, m_baa.downloading_speed)
        m_bb = m_b_ch["bb"]
        self.assertEqual(None, m_bb.downloading_speed)
        m_bba = m_bb.get_children()[0]
        self.assertEqual(None, m_bba.downloading_speed)
        m_bc = m_b_ch["bc"]
        self.assertEqual(None, m_bc.downloading_speed)
        m_bca = m_bc.get_children()[0]
        self.assertEqual(None, m_bca.downloading_speed)
        m_bd = m_b_ch["bd"]
        self.assertEqual(None, m_bd.downloading_speed)
        m_c = model.get_file("c")
        self.assertEqual(None, m_c.downloading_speed)
        m_d = model.get_file("d")
        self.assertEqual(None, m_d.downloading_speed)
        m_d_ch = {m.name: m for m in model.get_file("d").get_children()}
        m_da = m_d_ch["da"]
        self.assertEqual(None, m_da.downloading_speed)

    def test_build_children_eta(self):
        model = self.__build_test_model_children_tree_1()
        m_a = model.get_file("a")
        self.assertEqual(None, m_a.eta)
        m_a_ch = {m.name: m for m in model.get_file("a").get_children()}
        m_aa = m_a_ch["aa"]
        self.assertEqual(None, m_aa.eta)
        m_ab = m_a_ch["ab"]
        self.assertEqual(None, m_ab.eta)
        m_b = model.get_file("b")
        self.assertEqual(1000, m_b.eta)
        m_b_ch = {m.name: m for m in model.get_file("b").get_children()}
        m_ba = m_b_ch["ba"]
        self.assertEqual(None, m_ba.eta)
        m_baa = m_ba.get_children()[0]
        self.assertEqual(500, m_baa.eta)
        m_bb = m_b_ch["bb"]
        self.assertEqual(None, m_bb.eta)
        m_bba = m_bb.get_children()[0]
        self.assertEqual(None, m_bba.eta)
        m_bc = m_b_ch["bc"]
        self.assertEqual(None, m_bc.eta)
        m_bca = m_bc.get_children()[0]
        self.assertEqual(None, m_bca.eta)
        m_bd = m_b_ch["bd"]
        self.assertEqual(None, m_bd.eta)
        m_c = model.get_file("c")
        self.assertEqual(None, m_c.eta)
        m_d = model.get_file("d")
        self.assertEqual(None, m_d.eta)
        m_d_ch = {m.name: m for m in model.get_file("d").get_children()}
        m_da = m_d_ch["da"]
        self.assertEqual(None, m_da.eta)

    @patch("controller.model_builder.Extract")
    def test_build_sets_is_extractable(self, mock_extract_module):
        mock_is_archive_fast = mock_extract_module.is_archive_fast
        is_archive_list = []

        def _is_archive_fast(name: str):
            return name in is_archive_list
        mock_is_archive_fast.side_effect = _is_archive_fast

        # Root local file
        self.model_builder.clear()
        is_archive_list = ["a"]
        self.model_builder.set_local_files([SystemFile("a", 10, False), SystemFile("b", 10, False)])
        model = self.model_builder.build_model()
        self.assertTrue(model.get_file("a").is_extractable)
        self.assertFalse(model.get_file("b").is_extractable)

        # Root remote file
        self.model_builder.clear()
        is_archive_list = ["b"]
        self.model_builder.set_remote_files([SystemFile("a", 10, False), SystemFile("b", 10, False)])
        model = self.model_builder.build_model()
        self.assertFalse(model.get_file("a").is_extractable)
        self.assertTrue(model.get_file("b").is_extractable)

        # Directory with archive
        self.model_builder.clear()
        is_archive_list = ["aa"]
        a = SystemFile("a", 10, True)
        aa = SystemFile("aa", 10, False)
        a.add_child(aa)
        self.model_builder.set_local_files([a])
        model = self.model_builder.build_model()
        self.assertTrue(model.get_file("a").is_extractable)
        self.assertEqual("aa", model.get_file("a").get_children()[0].name)
        self.assertTrue(model.get_file("a").get_children()[0].is_extractable)

        # Directory with non-archive
        self.model_builder.clear()
        is_archive_list = ["aa"]
        a = SystemFile("a", 10, True)
        aa = SystemFile("ab", 10, False)
        a.add_child(aa)
        self.model_builder.set_local_files([a])
        model = self.model_builder.build_model()
        self.assertFalse(model.get_file("a").is_extractable)
        self.assertEqual("ab", model.get_file("a").get_children()[0].name)
        self.assertFalse(model.get_file("a").get_children()[0].is_extractable)

        # Directory with archive and non-archive
        self.model_builder.clear()
        is_archive_list = ["ab"]
        a = SystemFile("a", 10, True)
        aa = SystemFile("aa", 10, False)
        ab = SystemFile("ab", 10, False)
        a.add_child(aa)
        a.add_child(ab)
        self.model_builder.set_local_files([a])
        model = self.model_builder.build_model()
        self.assertTrue(model.get_file("a").is_extractable)
        a_children = {f.name: f for f in model.get_file("a").get_children()}
        self.assertFalse(a_children["aa"].is_extractable)
        self.assertTrue(a_children["ab"].is_extractable)

        # Directory with archive and non-archive sub-directories
        self.model_builder.clear()
        is_archive_list = ["aba"]
        a = SystemFile("a", 10, True)
        aa = SystemFile("aa", 10, True)
        aaa = SystemFile("aaa", 10, False)
        ab = SystemFile("ab", 10, True)
        aba = SystemFile("aba", 10, False)
        a.add_child(aa)
        a.add_child(ab)
        aa.add_child(aaa)
        ab.add_child(aba)
        self.model_builder.set_local_files([a])
        model = self.model_builder.build_model()
        self.assertTrue(model.get_file("a").is_extractable)
        a_children = {f.name: f for f in model.get_file("a").get_children()}
        self.assertFalse(a_children["aa"].is_extractable)
        self.assertEqual("aaa", a_children["aa"].get_children()[0].name)
        self.assertFalse(a_children["aa"].get_children()[0].is_extractable)
        self.assertTrue(a_children["ab"].is_extractable)
        self.assertEqual("aba", a_children["ab"].get_children()[0].name)
        self.assertTrue(a_children["ab"].get_children()[0].is_extractable)

        # Directory name passes is_archive, but not file
        self.model_builder.clear()
        is_archive_list = ["a"]
        a = SystemFile("a", 10, True)
        aa = SystemFile("aa", 10, False)
        a.add_child(aa)
        self.model_builder.set_local_files([a])
        model = self.model_builder.build_model()
        self.assertFalse(model.get_file("a").is_extractable)
        self.assertEqual("aa", model.get_file("a").get_children()[0].name)
        self.assertFalse(model.get_file("a").get_children()[0].is_extractable)

    def test_build_transferred_size(self):
        # both remote and local
        self.model_builder.set_remote_files([SystemFile("a", 42, False)])
        self.model_builder.set_local_files([SystemFile("a", 22, False)])
        model = self.model_builder.build_model()
        self.assertEqual(22, model.get_file("a").transferred_size)

        # remote but no local
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 42, False)])
        model = self.model_builder.build_model()
        self.assertEqual(None, model.get_file("a").transferred_size)

        # local but no remote
        self.model_builder.clear()
        self.model_builder.set_local_files([SystemFile("a", 22, False)])
        model = self.model_builder.build_model()
        self.assertEqual(None, model.get_file("a").transferred_size)

        # local size larger than remote
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 42, False)])
        self.model_builder.set_local_files([SystemFile("a", 55, False)])
        model = self.model_builder.build_model()
        self.assertEqual(42, model.get_file("a").transferred_size)

        # active download prefers live transfer bytes
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 42, False)])
        self.model_builder.set_local_files([SystemFile("a", 22, False)])
        s = LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        s.total_transfer_state = LftpJobStatus.TransferState(33, 42, 0.75, 1000, 5)
        self.model_builder.set_lftp_statuses([s])
        model = self.model_builder.build_model()
        self.assertEqual(33, model.get_file("a").transferred_size)

        # downloading directories without an explicit live root value still
        # aggregate child live bytes
        self.model_builder.clear()
        remote_root = SystemFile("root", 100, True)
        remote_child = SystemFile("child", 100, False)
        remote_root.add_child(remote_child)
        local_root = SystemFile("root", 0, True)
        local_child = SystemFile("child", 0, False)
        local_root.add_child(local_child)
        status = LftpJobStatus(0, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "root", "")
        status.total_transfer_state = LftpJobStatus.TransferState(None, 100, None, 1000, 5)
        status.add_active_file_transfer_state("child", LftpJobStatus.TransferState(18, 100, 0.18, 500, 3))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_lftp_statuses([status])
        model = self.model_builder.build_model()
        self.assertEqual(18, model.get_file("root").transferred_size)

        # both remote and local directory (but no children specified)
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 42, True)])
        self.model_builder.set_local_files([SystemFile("a", 22, True)])
        model = self.model_builder.build_model()
        self.assertEqual(0, model.get_file("a").transferred_size)

        # remote only directory
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 42, True)])
        model = self.model_builder.build_model()
        self.assertEqual(set(), model.get_file_names())

        # local only directory
        self.model_builder.clear()
        self.model_builder.set_local_files([SystemFile("a", 22, True)])
        model = self.model_builder.build_model()
        self.assertEqual(None, model.get_file("a").transferred_size)

    def test_build_staging_directory_without_live_status_is_marked_downloaded(self):
        self.model_builder.clear()
        self.model_builder.set_remote_files([SystemFile("a", 42, True)])
        self.model_builder.set_local_files([SystemFile("a", 42, True, is_staging=True)])

        model = self.model_builder.build_model()

        staged_root = model.get_file("a")
        self.assertEqual(ModelFile.State.DOWNLOADED, staged_root.state)
        self.assertEqual(42, staged_root.transferred_size)
        self.assertEqual(100, staged_root.download_progress)

    def test_staged_root_requires_rendered_leaf_bytes_even_when_root_total_matches(self):
        pair_id = "pair-a"
        root_id = ModelFile.build_file_id("folder", pair_id)
        remote = SystemFile("folder", 42, True)
        remote.path_pair_id = pair_id
        remote.add_child(SystemFile("leaf.bin", 42, False))
        for has_leaf in (False, True):
            with self.subTest(has_leaf=has_leaf):
                builder = ModelBuilder()
                stage = SystemFile("folder", 42, True, is_staging=True)
                stage.path_pair_id = pair_id
                if has_leaf:
                    stage.add_child(SystemFile("leaf.bin", 42, False, is_staging=True))
                builder.set_remote_files([remote])
                builder.set_local_files([stage])

                full = builder.build_model().published_file(root_id)
                scoped = builder.build_progressive_roots([stage], [remote], set()).published_file(root_id)
                for row in (full, scoped):
                    self.assertEqual(ModelFile.State.DOWNLOADED if has_leaf else ModelFile.State.DEFAULT,
                                     row.state)
                    self.assertIs(has_leaf, row.complete_local_coverage)
                self.assertEqual([ModelFile.State.DEFAULT], [
                    child.state for child in builder.build_model().get_file(root_id).iter_children()
                ])

    def test_complete_staged_regular_root_keeps_retirement_after_recent_status(self):
        remote = SystemFile("file.bin", 100, False)
        stage = SystemFile("file.bin", 100, False, is_staging=True)
        builder = ModelBuilder()
        builder.set_remote_files([remote])
        builder.set_local_files([stage])
        status = LftpJobStatus(7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "file.bin", "")
        status.total_transfer_state = LftpJobStatus.TransferState(70, 100, 70, 4, 5)
        builder.set_lftp_statuses([status])
        self.assertEqual(ModelFile.State.DOWNLOADING, builder.build_model().get_file("file.bin").state)

        builder.set_lftp_statuses([])
        row = builder.build_model().published_file("file.bin")

        self.assertEqual(ModelFile.State.DOWNLOADED, row.state)
        self.assertEqual((100, 100, None, None),
                         (row.transferred_size, row.download_progress, row.downloading_speed, row.eta))

    def test_build_local_created_timestamp(self):
        self.model_builder.set_local_files([
            SystemFile("a", 42, False, time_created=datetime(2018, 11, 9, 21, 40, 18)),
            SystemFile("b", 42, False)
        ])
        model = self.model_builder.build_model()
        self.assertEqual(datetime(2018, 11, 9, 21, 40, 18),
                         model.get_file("a").local_created_timestamp)
        self.assertIsNone(model.get_file("b").local_created_timestamp)

    def test_build_local_modified_timestamp(self):
        self.model_builder.set_local_files([
            SystemFile("a", 42, False, time_modified=datetime(2018, 11, 9, 21, 40, 18)),
            SystemFile("b", 42, False)
        ])
        model = self.model_builder.build_model()
        self.assertEqual(datetime(2018, 11, 9, 21, 40, 18),
                         model.get_file("a").local_modified_timestamp)
        self.assertIsNone(model.get_file("b").local_modified_timestamp)

    def test_build_remote_created_timestamp(self):
        self.model_builder.set_remote_files([
            SystemFile("a", 42, False, time_created=datetime(2018, 11, 9, 21, 40, 18)),
            SystemFile("b", 42, False)
        ])
        model = self.model_builder.build_model()
        self.assertEqual(datetime(2018, 11, 9, 21, 40, 18),
                         model.get_file("a").remote_created_timestamp)
        self.assertIsNone(model.get_file("b").remote_created_timestamp)

    def test_build_remote_modified_timestamp(self):
        self.model_builder.set_remote_files([
            SystemFile("a", 42, False, time_modified=datetime(2018, 11, 9, 21, 40, 18)),
            SystemFile("b", 42, False)
        ])
        model = self.model_builder.build_model()
        self.assertEqual(datetime(2018, 11, 9, 21, 40, 18),
                         model.get_file("a").remote_modified_timestamp)
        self.assertIsNone(model.get_file("b").remote_modified_timestamp)

    def test_rebuild(self):
        remote_files = [SystemFile("a", 0, False), SystemFile("b", 0, False)]
        local_files = [SystemFile("b", 0, False), SystemFile("c", 0, False)]
        statuses = [LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "b", ""),
                    LftpJobStatus(0, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "d", "")]
        self.model_builder.set_remote_files(remote_files)
        self.model_builder.set_local_files(local_files)
        self.model_builder.set_lftp_statuses(statuses)
        model = self.model_builder.build_model()
        self.assertEqual({"a", "b", "c", "d"}, model.get_file_names())

        self.assertFalse(self.model_builder.has_changes())

        # Set without any changes
        remote_files = [SystemFile("a", 0, False), SystemFile("b", 0, False)]
        self.model_builder.set_remote_files(remote_files)
        self.assertFalse(self.model_builder.has_changes())
        model = self.model_builder.build_model()
        self.assertEqual({"a", "b", "c", "d"}, model.get_file_names())

        # Set with changes
        remote_files = [SystemFile("b", 0, False), SystemFile("e", 0, False)]
        self.model_builder.set_remote_files(remote_files)
        self.assertTrue(self.model_builder.has_changes())
        model = self.model_builder.build_model()
        self.assertEqual({"b", "c", "d", "e"}, model.get_file_names())

    def test_conflicting_duplicate_lftp_roots_fail_closed_in_full_build(self):
        remote = SystemFile("active.bin", 100, False)
        local = SystemFile("active.bin", 25, False)
        first = LftpJobStatus(
            1, LftpJobStatus.Type.GET, LftpJobStatus.State.RUNNING,
            "active.bin", "",
        )
        first.total_transfer_state = LftpJobStatus.TransferState(26, 100, 26, 1, 1)
        second = LftpJobStatus(
            1, LftpJobStatus.Type.GET, LftpJobStatus.State.RUNNING,
            "active.bin", "",
        )
        second.total_transfer_state = LftpJobStatus.TransferState(80, 100, 80, 1, 1)

        self.model_builder.set_remote_files([remote])
        self.model_builder.set_local_files([local])
        self.model_builder.set_lftp_statuses([first, second])

        model = self.model_builder.build_model()

        # Duplicate raw rows are ambiguous, so neither counter may become
        # authoritative through the full builder fallback.
        self.assertEqual(ModelFile.State.DEFAULT, model.get_file("active.bin").state)
        self.assertEqual(25, model.get_file("active.bin").transferred_size)
        self.assertIsNone(model.get_file("active.bin").download_progress)

    def test_rebuild_on_active_files(self):
        self.assertTrue(self.model_builder.has_changes())

        # Initial set
        self.model_builder.set_active_files([
            SystemFile("a", 10),
            SystemFile("b", 20)
        ])
        self.model_builder.build_model()
        self.assertFalse(self.model_builder.has_changes())

        # Equal active snapshots are no-ops; rebuilding them would starve
        # status-only root deltas behind a full model walk.
        self.model_builder.set_active_files([
            SystemFile("a", 10),
            SystemFile("b", 20)
        ])
        self.assertFalse(self.model_builder.has_changes())
        self.model_builder.build_model()

        # Invalidates when the active overlay is cleared after previously being populated
        self.model_builder.set_active_files([])
        self.assertTrue(self.model_builder.has_changes())

    def test_unknown_pair_addition_preserves_clean_cache_and_blocks_queue_safety(self):
        path_pair_id = "pair-a"
        base_mtime_ns = 1_786_400_003_000_000_000
        remote_root = SystemFile("release", 1, True, mtime_ns=base_mtime_ns)
        remote_root.path_pair_id = path_pair_id
        remote_root.add_child(SystemFile("existing.mkv", 1, False, mtime_ns=base_mtime_ns + 100))
        local_root = SystemFile("release", 1, True, mtime_ns=base_mtime_ns)
        local_root.path_pair_id = path_pair_id
        local_root.add_child(SystemFile("existing.mkv", 1, False, mtime_ns=base_mtime_ns))
        file_id = ModelFile.build_file_id("release", path_pair_id)
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        cached = self.model_builder.build_model()
        self.assertEqual(("existing.mkv",), self.model_builder.get_trusted_final_leaf_paths(file_id))

        self.model_builder.set_unknown_local_path_pair_ids({path_pair_id})

        self.assertEqual(frozenset({path_pair_id}), self.model_builder.unknown_local_path_pair_ids_snapshot())
        self.assertFalse(self.model_builder.has_changes())
        self.assertIs(cached, self.model_builder.build_model())
        self.assertEqual((), self.model_builder.get_trusted_final_leaf_paths(file_id))

    def test_unknown_pair_addition_rebuilds_cached_deleted_root(self):
        path_pair_id = "pair-a"
        remote = SystemFile("remote", 1, False)
        remote.path_pair_id = path_pair_id
        file_id = ModelFile.build_file_id("remote", path_pair_id)
        self.model_builder.set_remote_files([remote])
        self.model_builder.set_downloaded_files({file_id})
        cached = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.DELETED, cached.get_file(file_id).state)

        self.model_builder.set_unknown_local_path_pair_ids({path_pair_id})

        self.assertTrue(self.model_builder.has_changes())
        self.assertNotEqual(ModelFile.State.DELETED, self.model_builder.build_model().get_file(file_id).state)

    def test_unknown_pair_removal_rebuilds_and_restores_deleted_root(self):
        path_pair_id = "pair-a"
        remote = SystemFile("remote", 1, False)
        remote.path_pair_id = path_pair_id
        file_id = ModelFile.build_file_id("remote", path_pair_id)
        self.model_builder.set_remote_files([remote])
        self.model_builder.set_downloaded_files({file_id})
        self.model_builder.set_unknown_local_path_pair_ids({path_pair_id})
        self.assertNotEqual(ModelFile.State.DELETED, self.model_builder.build_model().get_file(file_id).state)

        self.model_builder.set_unknown_local_path_pair_ids(set())

        self.assertTrue(self.model_builder.has_changes())
        self.assertEqual(ModelFile.State.DELETED, self.model_builder.build_model().get_file(file_id).state)

    def test_remote_unknown_addition_preserves_only_the_same_live_mirror_delta(self):
        pair_id = "pair-a"
        remote = SystemFile("sample-directory", 40, True)
        remote.path_pair_id = pair_id
        remote.add_child(SystemFile("transfer.bin", 39, False, mtime_ns=1))
        remote.add_child(SystemFile("already.bin", 1, False, mtime_ns=1))
        staged = SystemFile("sample-directory", 0, True, is_staging=True)
        staged.path_pair_id = pair_id
        file_id = ModelFile.build_file_id(remote.name, pair_id)

        for case in ("same mirror", "new owner", "revoked owner", "Deleted root", "local source", "local unknown"):
            with self.subTest(case=case):
                builder = ModelBuilder()
                waiting = SystemFile("previous.bin", 10, False)
                waiting.path_pair_id = pair_id
                waiting_id = ModelFile.build_file_id(waiting.name, pair_id)
                builder.set_remote_files([remote, waiting])
                builder.set_active_files([staged])
                if case == "Deleted root":
                    builder.set_downloaded_files({waiting_id})
                if case == "local source":
                    local = SystemFile(remote.name, 1, True)
                    local.path_pair_id = pair_id
                    local.add_child(SystemFile("already.bin", 1, False, mtime_ns=1))
                    builder.set_local_files([local])
                running = self.__mixed_directory_status()
                running.path_pair_id = pair_id
                builder.set_lftp_statuses([running])
                published = builder.build_model()
                _, result = published.publish_active_lftp_root_counters(
                    {file_id: ActiveProgressOverlay(30, 12, 1, 25)},
                    {file_id: (running.id, running.type.value)}, lambda _: True,
                )
                self.assertEqual("accepted", result)
                next_stage = SystemFile(remote.name, 2, True, is_staging=True)
                next_stage.path_pair_id = pair_id
                next_stage.add_child(SystemFile("transfer.bin", 2, False, is_staging=True))
                builder.set_active_files([next_stage])
                next_status = self.__mixed_directory_status(13, job_id=2 if case == "new owner" else 1)
                next_status.path_pair_id = pair_id
                builder.set_lftp_statuses([next_status])
                if case == "revoked owner":
                    builder.evict_transfer_progress_for_lifecycle({file_id})
                self.assertTrue(builder.has_only_pending_active_transfer_delta())

                if case == "local unknown":
                    builder.set_unknown_local_path_pair_ids({pair_id})
                else:
                    builder.set_unknown_local_path_pair_ids({pair_id}, standing_local_progress_model=published)

                self.assertEqual(frozenset({pair_id}), builder.unknown_local_path_pair_ids_snapshot())
                self.assertEqual(case == "same mirror", builder.has_only_pending_active_transfer_delta())
                if case == "Deleted root":
                    self.assertNotEqual(ModelFile.State.DELETED, builder.build_model().get_file(waiting_id).state)

    def test_cache_invalidation_counters_are_fixed_and_count_changed_inputs(self):
        enabled = [True]
        diagnostics = PerformanceDiagnosticsCollector(lambda: enabled[0])
        self.model_builder.set_performance_diagnostics(diagnostics)

        self.model_builder.set_local_files([SystemFile("local", 10)])
        self.model_builder.set_local_files([SystemFile("local", 10)])
        self.model_builder.set_local_files([SystemFile("local", 11)])

        self.model_builder.set_remote_files([SystemFile("remote", 10)])
        self.model_builder.set_remote_files([SystemFile("remote", 10)])
        self.model_builder.set_remote_files([SystemFile("remote", 11)])

        self.model_builder.set_active_files([SystemFile("active", 10)])
        self.model_builder.set_active_files([SystemFile("active", 10)])

        status = LftpJobStatus(3, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "status", "flags")
        self.model_builder.set_lftp_statuses([status])
        self.model_builder.set_lftp_statuses([
            LftpJobStatus(3, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "status", "flags")
        ])
        changed_status = LftpJobStatus(3, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "status", "flags")
        self.model_builder.set_lftp_statuses([changed_status])

        self.model_builder.set_unknown_local_path_pair_ids({None})
        self.model_builder.set_unknown_local_path_pair_ids({None})
        self.model_builder.set_unknown_local_path_pair_ids({"movies"})

        self.model_builder.set_local_root_paths({None: "/local"})
        self.model_builder.set_downloaded_files({"downloaded"})
        self.model_builder.set_downloaded_files({"downloaded"})
        self.model_builder.set_downloaded_timestamps({"downloaded": 1.0})
        self.model_builder.set_extract_statuses([
            ExtractStatus("archive", False, ExtractStatus.State.EXTRACTING)
        ])
        self.model_builder.set_extracted_files({"archive"})
        self.model_builder.set_stopped_files({"stopped"})
        self.model_builder.set_move_failed_files({"failed"})
        self.model_builder.set_final_move_succeeded_files({"succeeded"})
        self.model_builder.set_validation_statuses([
            ValidateStatus("validated", ModelFile.State.VALIDATING)
        ])
        self.model_builder.request_rebuild()

        enabled[0] = False
        self.model_builder.set_remote_files([SystemFile("remote", 12)])
        enabled[0] = True
        counters = diagnostics.snapshot()["counters"]

        self.assertEqual(2, counters[MODEL_BUILDER_INVALIDATION_LOCAL_FILES])
        self.assertEqual(2, counters[MODEL_BUILDER_INVALIDATION_REMOTE_FILES])
        self.assertEqual(1, counters[MODEL_BUILDER_INVALIDATION_ACTIVE_FILES])
        self.assertEqual(2, counters[MODEL_BUILDER_INVALIDATION_LFTP_STATUSES])
        self.assertEqual(2, counters[MODEL_BUILDER_INVALIDATION_UNKNOWN_LOCAL_PAIRS])
        self.assertEqual(1, counters[MODEL_BUILDER_INVALIDATION_LOCAL_ROOT_PATHS])
        self.assertEqual(1, counters[MODEL_BUILDER_INVALIDATION_DOWNLOADED_FILES])
        self.assertEqual(1, counters[MODEL_BUILDER_INVALIDATION_DOWNLOADED_TIMESTAMPS])
        self.assertEqual(1, counters[MODEL_BUILDER_INVALIDATION_EXTRACT_STATUSES])
        self.assertEqual(1, counters[MODEL_BUILDER_INVALIDATION_EXTRACTED_FILES])
        self.assertEqual(1, counters[MODEL_BUILDER_INVALIDATION_STOPPED_FILES])
        self.assertEqual(1, counters[MODEL_BUILDER_INVALIDATION_MOVE_FAILED_FILES])
        self.assertEqual(1, counters[MODEL_BUILDER_INVALIDATION_FINAL_MOVE_SUCCEEDED_FILES])
        self.assertEqual(1, counters[MODEL_BUILDER_INVALIDATION_VALIDATION_STATUSES])
        self.model_builder.clear()
        counters = diagnostics.snapshot()["counters"]
        self.assertEqual(1, counters[MODEL_BUILDER_INVALIDATION_CLEAR])
        self.assertEqual(1, counters[MODEL_BUILDER_INVALIDATION_EXPLICIT])
        diagnostics.increment("model_builder_cache_invalidation:/private/path")
        self.assertNotIn("model_builder_cache_invalidation:/private/path", diagnostics.snapshot()["counters"])

    def test_setter_durations_are_recorded_and_fail_closed(self):
        diagnostics = PerformanceDiagnosticsCollector(lambda: True)
        self.model_builder.set_performance_diagnostics(diagnostics)

        self.model_builder.set_local_files([])
        self.model_builder.set_remote_files([])
        self.model_builder.set_active_files([])
        self.model_builder.set_lftp_statuses([])
        self.model_builder.set_stopped_files(set())

        durations = diagnostics.snapshot()["durations"]
        metrics = (
            DURATION_MODEL_BUILDER_SET_LOCAL_FILES,
            DURATION_MODEL_BUILDER_SET_REMOTE_FILES,
            DURATION_MODEL_BUILDER_SET_ACTIVE_FILES,
            DURATION_MODEL_BUILDER_SET_LFTP_STATUSES,
            DURATION_MODEL_BUILDER_SET_STOPPED_FILES,
        )
        for metric in metrics:
            self.assertEqual(1, durations[metric]["count"])
            self.assertGreaterEqual(durations[metric]["total_wall_seconds"], 0.0)

        disabled = PerformanceDiagnosticsCollector(lambda: False)
        disabled_builder = ModelBuilder()
        disabled_builder.set_performance_diagnostics(disabled)
        disabled_builder.set_local_files([])
        disabled_builder.set_remote_files([])
        disabled_builder.set_active_files([])
        disabled_builder.set_lftp_statuses([])
        disabled_builder.set_stopped_files(set())
        self.assertEqual({}, disabled.snapshot()["durations"])

        class FailingDiagnostics:
            @staticmethod
            def begin_duration(_metric):
                raise RuntimeError("diagnostic begin failure")

            @staticmethod
            def finish_duration(_metric, _started_at):
                raise RuntimeError("diagnostic finish failure")

        self.model_builder.set_performance_diagnostics(FailingDiagnostics())
        self.model_builder.set_local_files([])
        self.model_builder.set_remote_files([])
        self.model_builder.set_active_files([])
        self.model_builder.set_lftp_statuses([])
        self.model_builder.set_stopped_files(set())

    def test_setter_finishes_with_the_current_duration_recorder(self):
        begun = MagicMock()
        current = MagicMock()
        token = object()

        def begin(_metric):
            self.model_builder.set_performance_diagnostics(current)
            return token

        begun.begin_duration.side_effect = begin
        current.finish_duration.side_effect = RuntimeError("diagnostic finish failure")
        self.model_builder.set_performance_diagnostics(begun)

        self.model_builder.set_local_files([SystemFile("duration-fixture.bin", 22)])

        begun.begin_duration.assert_called_once_with(DURATION_MODEL_BUILDER_SET_LOCAL_FILES)
        begun.finish_duration.assert_not_called()
        current.finish_duration.assert_called_once_with(DURATION_MODEL_BUILDER_SET_LOCAL_FILES, token)
        self.assertEqual(22, self.model_builder.build_model().get_file("duration-fixture.bin").local_size)

    def test_rebuild_on_local_files(self):
        self.assertTrue(self.model_builder.has_changes())

        # Initial set
        self.model_builder.set_local_files([
            SystemFile("a", 10),
            SystemFile("b", 20)
        ])
        self.model_builder.build_model()
        self.assertFalse(self.model_builder.has_changes())

        # Does not invalidate on same
        self.model_builder.set_local_files([
            SystemFile("a", 10),
            SystemFile("b", 20)
        ])
        self.assertFalse(self.model_builder.has_changes())

        # Invalidate on different
        self.model_builder.set_local_files([
            SystemFile("a", 10),
            SystemFile("b", 21)
        ])
        self.assertTrue(self.model_builder.has_changes())

    def test_rebuild_on_remote_files(self):
        self.assertTrue(self.model_builder.has_changes())

        # Initial set
        self.model_builder.set_remote_files([
            SystemFile("a", 10),
            SystemFile("b", 20)
        ])
        self.model_builder.build_model()
        self.assertFalse(self.model_builder.has_changes())

        # Does not invalidate on same
        self.model_builder.set_remote_files([
            SystemFile("a", 10),
            SystemFile("b", 20)
        ])
        self.assertFalse(self.model_builder.has_changes())

        # Invalidate on different
        self.model_builder.set_remote_files([
            SystemFile("a", 10),
            SystemFile("b", 21)
        ])
        self.assertTrue(self.model_builder.has_changes())

    def test_rebuild_on_lftp_statuses(self):
        self.assertTrue(self.model_builder.has_changes())

        # Initial set
        s1 = LftpJobStatus(3, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "a", "flags")
        s1.total_transfer_state = LftpJobStatus.TransferState(100, 200, 50, 10, 50)
        s2 = LftpJobStatus(3, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "b", "flags")
        self.model_builder.set_lftp_statuses([s1, s2])
        self.model_builder.build_model()
        self.assertFalse(self.model_builder.has_changes())

        # Does not invalidate on same
        s1a = LftpJobStatus(3, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "a", "flags")
        s1a.total_transfer_state = LftpJobStatus.TransferState(100, 200, 50, 10, 50)
        s2a = LftpJobStatus(3, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "b", "flags")
        self.model_builder.set_lftp_statuses([s1a, s2a])
        self.assertFalse(self.model_builder.has_changes())

        # Invalidate on different
        s1b = LftpJobStatus(3, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "a", "flags")
        s1b.total_transfer_state = LftpJobStatus.TransferState(150, 200, 50, 10, 50)
        s2b = LftpJobStatus(3, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "b", "flags")
        self.model_builder.set_lftp_statuses([s1b, s2b])
        self.assertTrue(self.model_builder.has_changes())

    def test_rebuild_on_downloaded_files(self):
        self.assertTrue(self.model_builder.has_changes())

        # Initial set
        self.model_builder.set_downloaded_files({"a", "b"})
        self.model_builder.build_model()
        self.assertFalse(self.model_builder.has_changes())

        # Does not invalidate on same
        self.model_builder.set_downloaded_files({"a", "b"})
        self.assertFalse(self.model_builder.has_changes())

        # Invalidate on different
        self.model_builder.set_downloaded_files({"a", "c"})
        self.assertTrue(self.model_builder.has_changes())

    def test_clear_does_not_mutate_downloaded_files(self):
        downloaded_files = {"a", "b"}

        self.model_builder.set_downloaded_files(downloaded_files)
        self.model_builder.clear()

        self.assertEqual({"a", "b"}, downloaded_files)

    def test_clear_advances_downloaded_timestamp_overlay_generation(self):
        self.model_builder.set_downloaded_timestamps({"a": 1760000010.0})
        before_clear = self.model_builder.build_model()

        self.model_builder.clear()
        after_clear = self.model_builder.build_model()

        self.assertEqual(
            before_clear.downloaded_timestamp_overlay_generation + 1,
            after_clear.downloaded_timestamp_overlay_generation,
        )

    def test_rebuild_on_in_place_downloaded_file_mutation_after_reset(self):
        downloaded_files = {"a", "b"}

        self.model_builder.set_downloaded_files(downloaded_files)
        self.model_builder.build_model()
        self.assertFalse(self.model_builder.has_changes())

        downloaded_files.add("c")
        self.model_builder.set_downloaded_files(downloaded_files)

        self.assertTrue(self.model_builder.has_changes())

    def test_rebuild_on_extract_statuses(self):
        self.assertTrue(self.model_builder.has_changes())

        # Initial set
        self.model_builder.set_extract_statuses([
            ExtractStatus("a", True, ExtractStatus.State.EXTRACTING),
            ExtractStatus("a", True, ExtractStatus.State.EXTRACTING)
        ])
        self.model_builder.build_model()
        self.assertFalse(self.model_builder.has_changes())

        # Does not invalidate on same
        self.model_builder.set_extract_statuses([
            ExtractStatus("a", True, ExtractStatus.State.EXTRACTING),
            ExtractStatus("a", True, ExtractStatus.State.EXTRACTING)
        ])
        self.assertFalse(self.model_builder.has_changes())

        # Invalidate on different
        self.model_builder.set_extract_statuses([
            ExtractStatus("a", True, ExtractStatus.State.EXTRACTING),
            ExtractStatus("c", True, ExtractStatus.State.EXTRACTING)
        ])
        self.assertTrue(self.model_builder.has_changes())

    def test_rebuild_on_extracted_files(self):
        self.assertTrue(self.model_builder.has_changes())

        # Initial set
        self.model_builder.set_extracted_files({"a", "b"})
        self.model_builder.build_model()
        self.assertFalse(self.model_builder.has_changes())

        # Does not invalidate on same
        self.model_builder.set_extracted_files({"a", "b"})
        self.assertFalse(self.model_builder.has_changes())

        # Invalidate on different
        self.model_builder.set_extracted_files({"a", "c"})
        self.assertTrue(self.model_builder.has_changes())

    def test_build_model_applies_validation_status(self):
        self.model_builder.set_remote_files([SystemFile("a", 100, False)])
        self.model_builder.set_local_files([SystemFile("a", 100, False)])
        self.model_builder.set_validation_statuses([
            ValidateStatus(
                file_id="a",
                state=ModelFile.State.VALIDATING,
                progress=35,
                error=None,
                corrupt_chunks=None
            )
        ])

        model = self.model_builder.build_model()

        self.assertEqual(ModelFile.State.VALIDATING, model.get_file("a").state)
        self.assertEqual(35, model.get_file("a").validation_progress)

    def test_trace_disabled_is_noop_and_sse_metadata_absent(self):
        collector = self.__enable_trace(False)
        remote_file = SystemFile("a", 1000, False)
        local_file = SystemFile("a", 250, False)
        status = LftpJobStatus(7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "a", "")
        status.total_transfer_state = LftpJobStatus.TransferState(250, 1000, 25, 50, 15)
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        self.model_builder.set_lftp_statuses([status])
        self.model_builder.begin_stop_resume_trace_cycle(1)
        model = self.model_builder.build_model()
        self.model_builder.finish_stop_resume_trace_cycle(model, True)
        self.assertEqual([], self.__trace_entries(collector))
        self.assertIsNone(self.model_builder.stop_resume_trace_metadata_for_file(model.get_file("a")))

    def test_root_default_trace_emits_and_is_retrievable_without_raw_identity(self):
        remote_root = SystemFile("sample-directory", 20, True)
        remote_root.add_child(SystemFile("remote.bin", 20, False))
        local_root = SystemFile("sample-directory", 10, True)
        local_root.add_child(SystemFile("remote.bin", 10, False))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        collector = self.__enable_trace()

        model = self.model_builder.build_model()
        root = model.get_file("sample-directory")

        self.assertEqual(ModelFile.State.DEFAULT, root.state)
        entries = [
            entry for entry in self.__trace_entries(collector, include_root_decisions=True)
            if entry["message"] == "root_default_decision"
        ]
        self.assertEqual(1, len(entries))
        entry = entries[0]
        self.assertEqual("root_default_decision", entry["message"])
        self.assertIsNone(entry["file_id"])
        self.assertIsNone(entry["path_pair_id"])
        self.assertTrue(entry["corr_id"])
        self.assertNotIn("sample-directory", str(entry))
        self.assertNotIn("remote.bin", str(entry))
        self.assertEqual(1, len([
            candidate for candidate in collector.snapshot(corr_id=entry["corr_id"])["entries"]
            if candidate["message"] == "root_default_decision"
        ]))
        details = entry["details"]
        self.assertEqual("model_builder.root_default_decision.v2", details["schema"])
        self.assertEqual("presentation_coverage_incomplete", details["reason"])
        self.assertEqual("default", details["root_state"])
        self.assertFalse(details["presence"]["status"])
        self.assertFalse(details["lifecycle"]["explicit_stop"])
        self.assertFalse(details["lifecycle"]["marker_present"])
        self.assertFalse(details["lifecycle"]["transfer_hint_present"])
        self.assertFalse(details["coverage"]["effective_tree_proof"])
        self.assertNotIn("strict_lifecycle", details)
        self.assertTrue(details["coverage"]["remote_leaves_present"])
        self.assertFalse(details["coverage"]["covered_remote_leaves_present"])
        self.__assert_no_exact_count_fields(details)
        self.assertNotIn("remote_leaf_count", details["coverage"])
        self.assertNotIn("covered_remote_leaf_count", details["coverage"])
        self.assertNotIn("mismatch_count", details["type"])
        self.assertNotIn("collision_node_count", details["staging"])
        self.assertNotIn("unmatched_staging_leaf_count", details["staging"])

    def test_root_trace_emits_remote_only_coverage_failure(self):
        remote_root = SystemFile("sample-directory", 20, True)
        remote_root.add_child(SystemFile("remote.bin", 20, False))
        self.model_builder.set_remote_files([remote_root])
        collector = self.__enable_trace()

        model = self.model_builder.build_model()
        entries = [
            entry for entry in self.__trace_entries(collector, include_root_decisions=True)
            if entry["message"] == "root_default_decision"
        ]

        self.assertEqual(ModelFile.State.DEFAULT, model.get_file("sample-directory").state)
        self.assertEqual(1, len(entries))
        entry = entries[0]
        self.assertEqual("root_default_decision", entry["message"])
        self.assertIsNone(entry["file_id"])
        self.assertIsNone(entry["path_pair_id"])
        self.assertNotIn("sample-directory", str(entry))
        self.assertNotIn("remote.bin", str(entry))
        self.assertEqual(1, len(collector.snapshot(corr_id=entry["corr_id"])["entries"]))
        self.assertEqual("local_absent", entry["details"]["reason"])
        self.assertTrue(entry["details"]["presence"]["remote"])
        self.assertFalse(entry["details"]["presence"]["local"])
        self.assertFalse(entry["details"]["lifecycle"]["explicit_stop"])

    def test_root_trace_emits_move_failed_marker_decision(self):
        remote_file = SystemFile("failed.bin", 10, False)
        local_file = SystemFile("failed.bin", 10, False)
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        self.model_builder.set_move_failed_files({ModelFile.build_file_id("failed.bin", None)})
        collector = self.__enable_trace()

        model = self.model_builder.build_model()
        entries = [
            entry for entry in self.__trace_entries(collector, include_root_decisions=True)
            if entry["message"] == "root_default_decision"
        ]

        self.assertEqual(ModelFile.State.MOVE_FAILED, model.get_file("failed.bin").state)
        self.assertEqual(1, len(entries))
        details = entries[0]["details"]
        self.assertEqual("move_failed", details["reason"])
        self.assertTrue(details["lifecycle"]["marker_present"])
        self.assertTrue(details["lifecycle"]["move_failed"])
        self.assertNotIn("remote_leaf_count", details["coverage"])

    def test_root_trace_emits_explicit_stop_for_covered_root(self):
        remote_file = SystemFile("sample-file", 100, False)
        local_file = SystemFile("sample-file", 100, False)
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        self.model_builder.set_stopped_files({"sample-file"})
        collector = self.__enable_trace()

        model = self.model_builder.build_model()
        entries = [
            entry for entry in self.__trace_entries(collector, include_root_decisions=True)
            if entry["message"] == "root_default_decision"
        ]

        self.assertEqual(ModelFile.State.DOWNLOADED, model.get_file("sample-file").state)
        self.assertEqual(1, len(entries))
        entry = entries[0]
        self.assertEqual("root_default_decision", entry["message"])
        self.assertIsNone(entry["file_id"])
        self.assertIsNone(entry["path_pair_id"])
        self.assertNotIn("sample-file", str(entry))
        self.assertEqual(1, len([
            candidate for candidate in collector.snapshot(corr_id=entry["corr_id"])["entries"]
            if candidate["message"] == "root_default_decision"
        ]))
        self.assertEqual("explicit_stop", entry["details"]["reason"])
        self.assertTrue(entry["details"]["coverage"]["presentation"])
        self.assertTrue(entry["details"]["lifecycle"]["explicit_stop"])

    def test_root_default_trace_changed_reason_reemits(self):
        remote_root = SystemFile("sample-directory", 20, True)
        remote_root.add_child(SystemFile("remote.bin", 20, False))
        local_root = SystemFile("sample-directory", 10, True)
        local_root.add_child(SystemFile("remote.bin", 10, False))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        collector = self.__enable_trace()

        self.model_builder.build_model()
        first = self.__trace_entries(collector, include_root_decisions=True)
        first_root_entries = [entry for entry in first if entry["message"] == "root_default_decision"]
        self.model_builder.set_stopped_files({"sample-directory"})
        self.model_builder.build_model()
        second = self.__trace_entries(collector, include_root_decisions=True)
        root_entries = [entry for entry in second if entry["message"] == "root_default_decision"]

        self.assertEqual(1, len(first_root_entries))
        self.assertEqual(2, len(root_entries))
        self.assertNotEqual(
            first_root_entries[0]["details"]["reason"], root_entries[1]["details"]["reason"],
        )
        self.assertEqual("explicit_stop", root_entries[1]["details"]["reason"])
        self.assertTrue(root_entries[1]["details"]["lifecycle"]["explicit_stop"])
        self.assertEqual(first_root_entries[0]["corr_id"], root_entries[1]["corr_id"])

    def test_root_default_trace_identical_decision_records_each_build(self):
        remote_root = SystemFile("sample-directory", 20, True)
        remote_root.add_child(SystemFile("remote.bin", 20, False))
        local_root = SystemFile("sample-directory", 10, True)
        local_root.add_child(SystemFile("remote.bin", 10, False))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        collector = self.__enable_trace()

        self.model_builder.build_model()
        self.model_builder.request_rebuild()
        self.model_builder.build_model()

        self.assertEqual(2, len([
            entry for entry in self.__trace_entries(collector, include_root_decisions=True)
            if entry["message"] == "root_default_decision"
        ]))

    def test_root_default_trace_disabled_produces_no_event(self):
        remote_root = SystemFile("sample-directory", 20, True)
        remote_root.add_child(SystemFile("remote.bin", 20, False))
        local_root = SystemFile("sample-directory", 10, True)
        local_root.add_child(SystemFile("remote.bin", 10, False))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        collector = self.__enable_trace(False)

        model = self.model_builder.build_model()

        self.assertEqual(ModelFile.State.DEFAULT, model.get_file("sample-directory").state)
        self.assertEqual([], self.__trace_entries(collector, include_root_decisions=True))

    def test_root_default_trace_category_gate_skips_coverage_and_correlation_work(self):
        remote_root = SystemFile("sample-directory", 20, True)
        remote_root.add_child(SystemFile("remote.bin", 20, False))
        local_root = SystemFile("sample-directory", 10, True)
        local_root.add_child(SystemFile("remote.bin", 10, False))

        class CategoryGate:
            def is_effectively_enabled(self, category, level="info"):
                return category != "queue.exclusion"

            def record(self, *args, **kwargs):
                raise AssertionError("disabled root breadcrumb was emitted")

        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        self.model_builder.set_stop_resume_trace_breadcrumb(CategoryGate())
        with patch.object(
                ModelBuilder,
                "_ModelBuilder__root_trace_coverage_categories",
                side_effect=AssertionError("disabled root diagnostics were built"),
        ):
            model = self.model_builder.build_model()

        self.assertEqual(ModelFile.State.DEFAULT, model.get_file("sample-directory").state)

    def test_mixed_root_decision_matrix_preserves_downloaded_stopped_boundary(self):
        """Reproduce split-root coverage, collision, and explicit-stop outcomes."""
        root_name = "opaque-root"
        final_name = "opaque-final"
        staging_name = "opaque-staging"
        collision_name = "opaque-collision"
        remote_root = SystemFile(root_name, 20, True)
        remote_root.add_child(SystemFile(final_name, 10, False, mtime_ns=1_000_000_000))
        remote_root.add_child(SystemFile(staging_name, 10, False, mtime_ns=2_000_000_000))

        def local_tree(staging_size: int, collision: bool = False) -> SystemFile:
            local_root = SystemFile(root_name, 10 + staging_size, True)
            local_root.add_child(SystemFile(final_name, 10, False, mtime_ns=1_000_000_000))
            local_root.add_child(SystemFile(
                staging_name,
                staging_size,
                False,
                is_staging=True,
                mtime_ns=2_000_000_000,
            ))
            if collision:
                local_root.has_staging_collision = True
                collision_root = SystemFile(collision_name, 0, True, is_staging=True)
                collision_root.has_staging_collision = True
                local_root.add_child(collision_root)
            return local_root

        def build_case(case: str):
            builder = ModelBuilder()
            collector = BreadcrumbTraceCollector(
                lambda: True,
                policy={"default": "off", "rules": {"model.mixed_root": "info"}},
            )
            builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
            builder.set_remote_files([remote_root])

            # Accepted decisions are intentionally coalesced on their first
            # observation.  Prime non-partial cases with a rejected build so
            # the changed accepted decision is retained as evidence.
            if case == "partial":
                builder.set_local_files([local_tree(5)])
            else:
                builder.set_local_files([local_tree(5)])
                builder.build_model()
                builder.set_local_files([local_tree(10, collision=case == "collision")])
                if case == "explicit_stop":
                    builder.set_stopped_files({root_name})

            model = builder.build_model()
            root = model.get_file(root_name)
            entries = [
                entry for entry in self.__trace_entries(
                    collector,
                    include_root_decisions=True,
                )
                if entry["message"] == "mixed_root_decision"
            ]
            return root, entries

        expected = {
            "partial": {
                "coverage": ("rejected", "partial"),
                "promotion": ("rejected", "partial"),
                "visible": "stopped",
                "model_state": ModelFile.State.DEFAULT,
                "coverage_complete": False,
                "explicit_stop": False,
            },
            "complete": {
                "coverage": ("accepted", "complete"),
                "promotion": ("accepted", "complete"),
                "visible": "moving",
                "model_state": ModelFile.State.DOWNLOADED,
                "coverage_complete": True,
                "explicit_stop": False,
            },
            "collision": {
                "coverage": ("rejected", "unmatched_collision"),
                "promotion": ("rejected", "unmatched_collision"),
                "visible": "stopped",
                "model_state": ModelFile.State.DEFAULT,
                "coverage_complete": False,
                "explicit_stop": False,
            },
            "explicit_stop": {
                "coverage": ("accepted", "complete"),
                "promotion": ("accepted", "complete"),
                "visible": "stopped",
                "model_state": ModelFile.State.DOWNLOADED,
                "coverage_complete": True,
                "explicit_stop": True,
            },
        }

        for case, assertions in expected.items():
            with self.subTest(case=case):
                root, entries = build_case(case)
                self.assertTrue(entries)
                for entry in entries:
                    self.assertEqual("model.mixed_root", entry["category"])
                    self.assertIsNone(entry["file_id"])
                    self.assertIsNone(entry["path_pair_id"])
                    self.assertIsNone(entry["path_pair_name"])
                    self.assertNotIn("opaque-", str(entry))
                    details = entry["details"]
                    self.assertEqual("model_builder.mixed_root.v1", details["schema"])
                    self.assertEqual(
                        {"matched", "missing", "partial", "extra_staging", "collision"},
                        set(details["counts"]),
                    )
                    self.assertEqual(
                        {"root": True, "local": True, "status": False},
                        details["presence"],
                    )

                latest = {}
                for entry in entries:
                    latest[entry["details"]["decision_kind"]] = entry["details"]
                self.assertEqual({"coverage", "promotion"}, set(latest))
                for decision_kind in ("coverage", "promotion"):
                    details = latest[decision_kind]
                    outcome, reason = assertions[decision_kind]
                    self.assertEqual(outcome, details["outcome"])
                    self.assertEqual(reason, details["reason"])
                if case == "collision":
                    self.assertEqual(1, latest["coverage"]["counts"]["collision"])
                    self.assertEqual(1, latest["coverage"]["counts"]["extra_staging"])

                self.assertEqual(assertions["model_state"], root.state)
                self.assertEqual(assertions["coverage_complete"], root.complete_local_coverage)
                self.assertEqual(assertions["explicit_stop"], root.explicitly_stopped)
                # The complete split root still has bytes in staging. Only
                # an explicit Stop changes that Moving phase to Stopped.
                self.assertEqual(
                    assertions["visible"],
                    Controller._model_record_visible_state(root),
                    "visible-state owner: Controller._model_record_visible_state",
                )

    def test_mixed_root_duplicate_names_keep_stop_scoped_to_path_pair(self):
        root_name = "sample-directory"
        final_name = "complete.bin"
        staging_name = "staging.bin"
        pair_a = "pair-a"
        pair_b = "pair-b"

        def root(path_pair_id: str, staging_size: int) -> tuple[SystemFile, SystemFile]:
            remote_root = SystemFile(root_name, 20, True)
            remote_root.path_pair_id = path_pair_id
            remote_root.add_child(SystemFile(final_name, 10, False, mtime_ns=1_000_000_000))
            remote_root.add_child(SystemFile(staging_name, 10, False, mtime_ns=2_000_000_000))
            local_root = SystemFile(root_name, 10 + staging_size, True)
            local_root.path_pair_id = path_pair_id
            local_root.add_child(SystemFile(final_name, 10, False, mtime_ns=1_000_000_000))
            local_root.add_child(SystemFile(
                staging_name,
                staging_size,
                False,
                is_staging=True,
                mtime_ns=2_000_000_000,
            ))
            return remote_root, local_root

        remote_a, partial_a = root(pair_a, 5)
        remote_b, partial_b = root(pair_b, 5)
        remote_files = [remote_a, remote_b]
        partial_local_files = [partial_a, partial_b]
        complete_a_remote, complete_a_local = root(pair_a, 10)
        complete_b_remote, complete_b_local = root(pair_b, 10)
        complete_local_files = [complete_a_local, complete_b_local]
        pair_a_id = ModelFile.build_file_id(root_name, pair_a)
        pair_b_id = ModelFile.build_file_id(root_name, pair_b)

        collector = BreadcrumbTraceCollector(
            lambda: True,
            policy={
                "default": "off",
                "rules": {
                    "model.mixed_root": "info",
                    "model.lifecycle": "info",
                    "queue.exclusion": "info",
                },
            },
        )
        self.model_builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
        self.model_builder.set_remote_files(remote_files)
        self.model_builder.set_local_files(partial_local_files)
        self.model_builder.build_model()

        # Publish complete coverage while stopping only pair A by its
        # canonical root identity.
        self.model_builder.set_remote_files([complete_a_remote, complete_b_remote])
        self.model_builder.set_local_files(complete_local_files)
        self.model_builder.set_stopped_files({pair_a_id})
        model = self.model_builder.build_model()

        pair_a_root = model.get_file(pair_a_id)
        pair_b_root = model.get_file(pair_b_id)
        self.assertTrue(pair_a_root.complete_local_coverage)
        self.assertTrue(pair_b_root.complete_local_coverage)
        self.assertTrue(pair_a_root.explicitly_stopped)
        self.assertFalse(pair_b_root.explicitly_stopped)
        self.assertEqual("stopped", Controller._model_record_visible_state(pair_a_root))
        self.assertEqual("moving", Controller._model_record_visible_state(pair_b_root))

        entries = self.__trace_entries(collector, include_root_decisions=True)
        mixed_entries = [
            entry for entry in entries if entry["message"] == "mixed_root_decision"
        ]
        self.assertEqual(4, len(mixed_entries))
        mixed_by_corr: dict[str, list[dict[str, object]]] = {}
        for entry in mixed_entries:
            self.assertEqual("model.mixed_root", entry["category"])
            self.assertIsNone(entry["file_id"])
            self.assertIsNone(entry["path_pair_id"])
            self.assertIsNone(entry["path_pair_name"])
            self.assertNotIn(root_name, str(entry))
            self.assertNotIn(final_name, str(entry))
            self.assertNotIn(staging_name, str(entry))
            mixed_by_corr.setdefault(entry["corr_id"], []).append(entry)
        expected_corr_by_pair = {
            opaque_trace_correlation(pair_a_id): pair_a,
            opaque_trace_correlation(pair_b_id): pair_b,
        }
        self.assertEqual(set(expected_corr_by_pair), set(mixed_by_corr))
        self.assertEqual(2, len(mixed_by_corr))
        promotions_by_pair = {}
        for corr_id, corr_entries in mixed_by_corr.items():
            self.assertEqual(2, len(corr_entries))
            self.assertEqual(
                {"coverage", "promotion"},
                {entry["details"]["decision_kind"] for entry in corr_entries},
            )
            promotion = next(
                entry["details"] for entry in corr_entries
                if entry["details"]["decision_kind"] == "promotion"
            )
            # These records describe the initial partial source, while the
            # authoritative terminal states are checked above.
            self.assertEqual("rejected", promotion["outcome"])
            promotions_by_pair[expected_corr_by_pair[corr_id]] = promotion["reason"]
        promotions_by_corr = {
            corr_id: [
                entry["details"]["reason"] for entry in corr_entries
                if entry["details"]["decision_kind"] == "promotion"
            ][-1]
            for corr_id, corr_entries in mixed_by_corr.items()
        }
        self.assertEqual({"partial"}, set(promotions_by_corr.values()))
        self.assertEqual({pair_a, pair_b}, set(promotions_by_pair))
        self.assertEqual({"partial"}, set(promotions_by_pair.values()))

        root_entries = [
            entry for entry in entries if entry["message"] == "root_default_decision"
        ]
        self.assertTrue(root_entries)
        for entry in root_entries:
            self.assertIsNone(entry["file_id"])
            self.assertIsNone(entry["path_pair_id"])
            self.assertIsNone(entry["path_pair_name"])
            self.assertNotIn(root_name, str(entry))
            self.assertNotIn(final_name, str(entry))
            self.assertNotIn(staging_name, str(entry))
        self.assertEqual(
            {"explicit_stop"},
            {entry["details"]["reason"] for entry in root_entries
             if entry["details"]["lifecycle"]["explicit_stop"]},
        )
        explicit_stop_entries = [
            entry for entry in root_entries
            if entry["details"]["lifecycle"]["explicit_stop"]
        ]
        self.assertEqual(1, len(explicit_stop_entries))
        self.assertIn(explicit_stop_entries[0]["corr_id"], mixed_by_corr)

    def test_mixed_root_trace_emits_for_ordinary_default_root(self):
        remote_root = SystemFile("sample-directory", 20, True)
        remote_root.add_child(SystemFile("remote.bin", 20, False))
        local_root = SystemFile("sample-directory", 10, True)
        local_root.add_child(SystemFile("remote.bin", 10, False))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        collector = self.__enable_mixed_root_trace()

        count_coverage = self.model_builder._ModelBuilder__mixed_root_coverage_counts
        with patch.object(self.model_builder, "_ModelBuilder__mixed_root_coverage_counts", wraps=count_coverage) as count:
            model = self.model_builder.build_model()
        count.assert_called_once_with(remote_root, local_root)

        entries = [
            entry for entry in self.__trace_entries(collector, include_root_decisions=True)
            if entry["message"] == "mixed_root_decision"
        ]
        self.assertEqual(ModelFile.State.DEFAULT, model.get_file("sample-directory").state)
        self.assertEqual({"coverage", "promotion"}, {
            entry["details"]["decision_kind"] for entry in entries
        })
        self.assertTrue(all(entry["category"] == "model.mixed_root" for entry in entries))
        self.assertTrue(all(
            entry["details"]["outcome"] == "rejected" for entry in entries
        ))
        coverage = next(
            entry for entry in entries
            if entry["details"]["decision_kind"] == "coverage"
        )
        promotion = next(entry for entry in entries if entry["details"]["decision_kind"] == "promotion")
        self.assertEqual(coverage["details"]["counts"], promotion["details"]["counts"])
        self.assertEqual("partial", coverage["details"]["reason"])
        self.assertEqual(1, coverage["details"]["counts"]["partial"])
        self.assertEqual(1, len([
            entry for entry in collector.snapshot(corr_id=coverage["corr_id"])["entries"]
            if entry["stage"] == coverage["stage"]
        ]))

    def test_mixed_root_trace_disabled_category_short_circuits_added_traversal(self):
        remote_root = SystemFile("sample-directory", 20, True)
        remote_root.add_child(SystemFile("remote.bin", 20, False))
        local_root = SystemFile("sample-directory", 10, True)
        local_root.add_child(SystemFile("remote.bin", 10, False))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        collector = BreadcrumbTraceCollector(
            lambda: True,
            policy={"default": "off", "rules": {"model.mixed_root": "off"}},
        )
        self.model_builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())

        with patch.object(
                ModelBuilder,
                "_ModelBuilder__mixed_root_coverage_counts",
                side_effect=AssertionError("disabled mixed-root trace traversed"),
        ), patch(
                "controller.model_builder.opaque_trace_correlation",
                side_effect=AssertionError("disabled mixed-root trace correlated"),
        ):
            model = self.model_builder.build_model()

        self.assertEqual(ModelFile.State.DEFAULT, model.get_file("sample-directory").state)
        self.assertEqual([], self.__trace_entries(collector, include_root_decisions=True))

    def test_mixed_root_trace_preserves_coverage_and_promotion_behavior(self):
        def build_case(local_root: Optional[SystemFile], stopped: bool, traced: bool):
            builder = ModelBuilder()
            remote_root = SystemFile("sample-directory", 20, True)
            remote_root.add_child(SystemFile("remote.bin", 20, False))
            builder.set_remote_files([remote_root])
            if local_root is not None:
                builder.set_local_files([local_root])
            if stopped:
                builder.set_stopped_files({"sample-directory"})
            collector = None
            if traced:
                collector = BreadcrumbTraceCollector(
                    lambda: True,
                    policy={"default": "off", "rules": {"model.mixed_root": "info"}},
                )
                builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
            model = builder.build_model()
            root = model.get_file("sample-directory")
            return root.state, root.complete_local_coverage, collector

        cases = [
            (SystemFile("sample-directory", 10, True), False),
            (SystemFile("sample-directory", 20, True), False),
            (SystemFile("sample-directory", 20, True), True),
        ]
        cases[0][0].add_child(SystemFile("remote.bin", 10, False))
        collision_child = SystemFile("remote.bin", 20, False, is_staging=True)
        collision_child.has_staging_collision = True
        cases[1][0].add_child(collision_child)
        cases[2][0].add_child(SystemFile("remote.bin", 20, False))
        for local_root, stopped in cases:
            with self.subTest(stopped=stopped):
                baseline = build_case(local_root, stopped, False)
                traced = build_case(local_root, stopped, True)
                self.assertEqual(baseline[:2], traced[:2])

    def test_local_source_adoption_trace_reports_top_level_join_and_is_finite(self):
        directory_root = SystemFile("private-directory-root", 20, True)
        directory_root.path_pair_id = "private-pair"
        nested_directory = SystemFile("nested-directory", 10, True)
        nested_directory.add_child(SystemFile("nested-file.bin", 10, False))
        directory_root.add_child(nested_directory)
        file_root = SystemFile("private-file-root.bin", 7, False)
        file_root.path_pair_id = "private-pair"
        collector = self.__enable_local_source_adoption_trace(max_entries=4)

        self.model_builder.set_local_files([directory_root, file_root])

        entries = [
            entry for entry in self.__trace_entries(collector, include_root_decisions=True)
            if entry["message"] == "local_source_adoption"
        ]
        self.assertEqual(1, len(entries))
        entry = entries[0]
        details = entry["details"]
        self.assertEqual("model_builder.local_source_adoption.v1", details["schema"])
        self.assertEqual("local_files_set", details["phase"])
        self.assertTrue(details["path_pair_known"])
        self.assertNotEqual("private-pair", details["path_pair_correlation"])
        self.assertFalse(details["source_generation_known"])
        self.assertEqual(
            (0, 0, 0),
            (
                details["current_root_count"],
                details["current_file_root_count"],
                details["current_directory_root_count"],
            ),
        )
        expected = (2, 1, 1)
        self.assertEqual(
            expected,
            (
                details["incoming_root_count"],
                details["incoming_file_root_count"],
                details["incoming_directory_root_count"],
            ),
        )
        self.assertEqual(
            expected,
            (
                details["committed_root_count"],
                details["committed_file_root_count"],
                details["committed_directory_root_count"],
            ),
        )
        self.assertNotIn("private-directory-root", str(entry))
        self.assertNotIn("private-file-root", str(entry))
        self.assertNotIn("nested-file.bin", str(entry))
        self.assertLess(len(json.dumps(entry)), 4096)

        # An identical setter call is not another semantic source adoption.
        with patch.object(
                self.model_builder,
                "_ModelBuilder__local_source_root_counts",
                side_effect=AssertionError("unchanged adoption performed count work"),
        ):
            self.model_builder.set_local_files([directory_root, file_root])
        entries = [
            entry for entry in self.__trace_entries(collector, include_root_decisions=True)
            if entry["message"] == "local_source_adoption"
        ]
        self.assertEqual(1, len(entries))

    def test_local_source_adoption_trace_distinguishes_selected_root_size_changes(self):
        root_id = ModelFile.build_file_id("selected-root.bin", "pair-a")
        self.model_builder._ModelBuilder__archive_trace.selector = root_id
        collector = self.__enable_local_source_adoption_trace()
        old_root = SystemFile("selected-root.bin", 4, False)
        old_root.path_pair_id = "pair-a"
        self.model_builder.set_local_files([old_root])

        updated_root = SystemFile("selected-root.bin", 9, False)
        updated_root.path_pair_id = "pair-a"
        self.model_builder.set_local_files([updated_root])

        same_size_replacement = SystemFile("selected-root.bin", 9, True)
        same_size_replacement.path_pair_id = "pair-a"
        same_size_replacement.add_child(SystemFile("different-private-child.bin", 9, False))
        self.model_builder.set_local_files([same_size_replacement])

        entries = [
            entry for entry in self.__trace_entries(collector, include_root_decisions=True)
            if entry["message"] == "local_source_adoption"
        ]
        self.assertEqual(3, len(entries))
        size_change = entries[-2]["details"]
        self.assertEqual(4, size_change["selected_current_size"])
        self.assertEqual(9, size_change["selected_incoming_size"])
        details = entries[-1]["details"]
        self.assertEqual("local_files_set", details["phase"])
        self.assertEqual(1, details["current_root_count"])
        self.assertEqual(1, details["incoming_root_count"])
        self.assertEqual(1, details["committed_root_count"])
        self.assertEqual(9, details["selected_current_size"])
        self.assertEqual(9, details["selected_incoming_size"])
        self.assertEqual(9, details["selected_committed_size"])
        self.assertTrue(details["selected_current_present"])
        self.assertTrue(details["selected_incoming_present"])
        self.assertTrue(details["selected_committed_present"])
        self.assertFalse(details["selected_current_same_incoming"])
        self.assertFalse(details["selected_current_same_committed"])
        self.assertTrue(details["selected_incoming_same_committed"])
        self.assertNotEqual(root_id, details["selected_root_ref"])
        self.assertNotIn("selected-root.bin", str(details))
        self.assertNotIn("different-private-child.bin", str(details))

    def test_local_source_adoption_trace_joins_authoritative_pair_commit(self):
        root = SystemFile("private-root", 4, True)
        root.path_pair_id = "private-pair"
        collector = self.__enable_local_source_adoption_trace()

        self.model_builder.replace_completed_pair_sources_for_full_rebuild(
            "private-pair", [root], [], set(),
        )

        entries = [
            entry for entry in self.__trace_entries(collector, include_root_decisions=True)
            if entry["message"] == "local_source_adoption"
        ]
        self.assertEqual(1, len(entries))
        details = entries[0]["details"]
        self.assertEqual("authoritative_pair_commit", details["phase"])
        self.assertEqual(0, details["current_root_count"])
        self.assertEqual(1, details["incoming_directory_root_count"])
        self.assertEqual(1, details["committed_directory_root_count"])
        self.assertFalse(details["source_generation_known"])
        self.assertNotIn("private-root", str(entries[0]))
        self.assertNotIn("private-pair", str(entries[0]))

    def test_completed_local_pair_replacement_preserves_remote_and_unrelated_unknown_scope(self):
        local_old = SystemFile("local-old.bin", 5)
        local_old.path_pair_id = "pair-a"
        local_other = SystemFile("local-other.bin", 8)
        local_other.path_pair_id = "pair-b"
        remote_a = SystemFile("remote-a.bin", 11)
        remote_a.path_pair_id = "pair-a"
        remote_b = SystemFile("remote-b.bin", 13)
        remote_b.path_pair_id = "pair-b"
        self.model_builder.set_local_files([local_old, local_other])
        self.model_builder.set_remote_files([remote_a, remote_b])
        self.model_builder.set_unknown_local_path_pair_ids({"pair-a", "pair-b"})

        local_new = SystemFile("local-new.bin", 3)
        local_new.path_pair_id = "pair-a"
        self.model_builder.replace_completed_pair_sources_for_full_rebuild(
            "pair-a", [local_new], None, {"pair-b"},
        )

        local_roots = {
            (root.path_pair_id, root.name): root
            for root in self.model_builder.local_source_roots_snapshot()
        }
        remote_roots = {
            (root.path_pair_id, root.name): root
            for root in self.model_builder.remote_source_roots_snapshot()
        }
        self.assertEqual({("pair-a", "local-new.bin"), ("pair-b", "local-other.bin")}, set(local_roots))
        self.assertEqual({("pair-a", "remote-a.bin"), ("pair-b", "remote-b.bin")}, set(remote_roots))
        self.assertEqual(frozenset({"pair-b"}), self.model_builder.unknown_local_path_pair_ids_snapshot())
        _, inventory = self.model_builder.local_library_inventory_snapshot()
        self.assertEqual((1, 3, "up_to_date"), (
            inventory["pair-a"].file_count, inventory["pair-a"].size, inventory["pair-a"].state,
        ))

        self.model_builder.replace_completed_pair_sources_for_full_rebuild(
            "pair-a", [], None, {"pair-b"},
        )
        local_roots = {
            (root.path_pair_id, root.name)
            for root in self.model_builder.local_source_roots_snapshot()
        }
        remote_roots = {
            (root.path_pair_id, root.name)
            for root in self.model_builder.remote_source_roots_snapshot()
        }
        self.assertEqual({("pair-b", "local-other.bin")}, local_roots)
        self.assertEqual({("pair-a", "remote-a.bin"), ("pair-b", "remote-b.bin")}, remote_roots)
        _, inventory = self.model_builder.local_library_inventory_snapshot()
        self.assertEqual((0, 0, "up_to_date"), (
            inventory["pair-a"].file_count, inventory["pair-a"].size, inventory["pair-a"].state,
        ))

    def test_completed_remote_pair_replacement_preserves_local_and_unknown_without_local_inventory_completion(self):
        local_a = SystemFile("local-a.bin", 5)
        local_a.path_pair_id = "pair-a"
        local_b = SystemFile("local-b.bin", 8)
        local_b.path_pair_id = "pair-b"
        remote_a_old = SystemFile("remote-a-old.bin", 11)
        remote_a_old.path_pair_id = "pair-a"
        remote_b = SystemFile("remote-b.bin", 13)
        remote_b.path_pair_id = "pair-b"
        self.model_builder.set_local_files([local_a, local_b])
        self.model_builder.set_remote_files([remote_a_old, remote_b])
        self.model_builder.set_unknown_local_path_pair_ids({"pair-a", "pair-b"})
        self.model_builder.observe_local_scan_result(
            {"pair-a"}, set(), {"pair-a"}, failed=False,
            enabled_path_pair_ids={"pair-a", "pair-b"},
        )
        inventory_revision_before, inventory_before = self.model_builder.local_library_inventory_snapshot()
        self.assertEqual("scanning", inventory_before["pair-a"].state)
        active_file = SystemFile("active.bin", 19, False)
        active_file.path_pair_id = "pair-a"
        active_status = LftpJobStatus(
            7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "",
        )
        active_status.path_pair_id = "pair-a"
        self.model_builder.set_active_files([active_file])
        self.model_builder.set_lftp_statuses([active_status])

        remote_a_new = SystemFile("remote-a-new.bin", 17)
        remote_a_new.path_pair_id = "pair-a"
        with patch.object(
                self.model_builder,
                "_ModelBuilder__record_local_inventory_after_pair_source_commit",
                wraps=self.model_builder._ModelBuilder__record_local_inventory_after_pair_source_commit,
        ) as local_inventory_completion:
            self.model_builder.replace_completed_pair_sources_for_full_rebuild(
                "pair-a", None, [remote_a_new], None,
            )
            local_inventory_completion.assert_not_called()
        inventory_revision_after, inventory_after = self.model_builder.local_library_inventory_snapshot()
        self.assertEqual(inventory_revision_before, inventory_revision_after)
        self.assertEqual("scanning", inventory_after["pair-a"].state)

        local_roots = {
            (root.path_pair_id, root.name)
            for root in self.model_builder.local_source_roots_snapshot()
        }
        remote_roots = {
            (root.path_pair_id, root.name)
            for root in self.model_builder.remote_source_roots_snapshot()
        }
        self.assertEqual({("pair-a", "local-a.bin"), ("pair-b", "local-b.bin")}, local_roots)
        self.assertEqual({("pair-a", "remote-a-new.bin"), ("pair-b", "remote-b.bin")}, remote_roots)
        self.assertEqual(
            frozenset({"pair-a", "pair-b"}),
            self.model_builder.unknown_local_path_pair_ids_snapshot(),
        )
        self.assertIs(active_file, self.model_builder._ModelBuilder__active_files[
            ModelFile.build_file_id("active.bin", "pair-a")
        ])
        self.assertIs(active_status, self.model_builder._ModelBuilder__lftp_statuses[
            ModelFile.build_file_id("active.bin", "pair-a")
        ])

    def test_local_source_adoption_pair_trace_uses_root_identity_without_deep_equality(self):
        builder = self.model_builder
        original_root = SystemFile("private-root", 4, True)
        original_root.path_pair_id = "private-pair"
        original_root.add_child(SystemFile("private-child.bin", 4, False))
        builder.replace_completed_pair_sources_for_full_rebuild(
            "private-pair", [original_root], [], set(),
        )
        collector = self.__enable_local_source_adoption_trace()

        replacement_root = SystemFile("private-root", 4, True)
        replacement_root.path_pair_id = "private-pair"
        replacement_root.add_child(SystemFile("private-child.bin", 4, False))
        with patch.object(
                SystemFile, "__eq__",
                side_effect=AssertionError("source adoption diagnostics compared SystemFile trees"),
        ):
            builder.replace_completed_pair_sources_for_full_rebuild(
                "private-pair", [replacement_root], [], set(),
            )

        entries = [
            entry for entry in self.__trace_entries(collector, include_root_decisions=True)
            if entry["message"] == "local_source_adoption"
        ]
        self.assertEqual(1, len(entries))
        details = entries[0]["details"]
        self.assertEqual("authoritative_pair_commit", details["phase"])
        self.assertEqual(1, details["current_root_count"])
        self.assertEqual(1, details["incoming_directory_root_count"])
        self.assertEqual(1, details["committed_directory_root_count"])

        with patch.object(
                builder,
                "_ModelBuilder__local_source_root_counts",
                side_effect=AssertionError("unchanged pair adoption performed count work"),
        ):
            builder.replace_completed_pair_sources_for_full_rebuild(
                "private-pair", [replacement_root], [], set(),
            )

    @unittest.skipIf(os.name == "nt", "Windows durable file acknowledgement is buffered/unverified")
    def test_local_source_adoption_trace_is_durable_and_finite(self):
        with tempfile.TemporaryDirectory() as path:
            collector = BreadcrumbTraceCollector(
                lambda: True,
                max_entries=1,
                policy={"default": "off", "rules": {"scan.root_shape": "info"}},
                durable_enabled=True,
                durable_path=path,
            )
            builder = ModelBuilder()
            builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
            directory_root = SystemFile("private-directory", 4, True)
            directory_root.path_pair_id = "private-pair"
            directory_root.add_child(SystemFile("private-child.bin", 4, False))
            builder.set_local_files([directory_root])

            self.assertTrue(collector.flush_durable(2.0))
            with open(os.path.join(path, "breadcrumbs.jsonl"), encoding="utf-8") as handle:
                records = [json.loads(line) for line in handle if line.strip()]
            entry = next(record for record in records if record.get("message") == "local_source_adoption")
            self.assertEqual(1, entry["details"]["committed_root_count"])
            self.assertEqual(1, entry["details"]["committed_directory_root_count"])
            self.assertNotIn("private-directory", json.dumps(entry))
            self.assertNotIn("private-child.bin", json.dumps(entry))
            self.assertNotIn("private-pair", json.dumps(entry))
            self.assertLess(len(json.dumps(entry)), 4096)
            collector.close()

    def test_local_root_scan_source_adopts_regular_data_but_binds_proofs_only_to_directories(self):
        builder = self.model_builder
        roots = (
            SystemFile("directory-root", 4, True),
            SystemFile("regular-root.bin", 5, False),
            SystemFile("staging-root.bin", 7, False, is_staging=True),
        )
        for root in roots:
            root.path_pair_id = "pair-a"
        source_ids = {
            ModelFile.build_file_id(root.name, root.path_pair_id): (root, "local-session", 4)
            for root in roots
        }

        builder.adopt_local_root_scan_sources(source_ids)

        adopted = {
            ModelFile.build_file_id(root.name, root.path_pair_id): root
            for root in builder.local_source_roots_snapshot()
        }
        self.assertEqual(set(source_ids), set(adopted))
        self.assertIs(roots[1], adopted[ModelFile.build_file_id("regular-root.bin", "pair-a")])
        staging_id = ModelFile.build_file_id("staging-root.bin", "pair-a")
        self.assertTrue(adopted[staging_id].is_staging)
        self.assertTrue(builder.has_current_local_root_scan_proof(
            ModelFile.build_file_id("directory-root", "pair-a"), "local-session", 4,
        ))
        directory_id = ModelFile.build_file_id("directory-root", "pair-a")
        self.assertTrue(builder.has_current_local_root_scan_proof(
            directory_id, "local-session", 4, expected_source=roots[0],
        ))
        equal_but_unowned = SystemFile("directory-root", 4, True)
        equal_but_unowned.path_pair_id = "pair-a"
        self.assertFalse(builder.has_current_local_root_scan_proof(
            directory_id, "local-session", 4, expected_source=equal_but_unowned,
        ))
        self.assertFalse(builder.has_current_local_root_scan_proof(
            directory_id, "other-session", 4, expected_source=roots[0],
        ))
        self.assertFalse(builder.has_current_local_root_scan_proof(
            directory_id, "local-session", 5, expected_source=roots[0],
        ))
        self.assertFalse(builder.has_current_local_root_scan_proof(
            ModelFile.build_file_id("regular-root.bin", "pair-a"), "local-session", 4,
        ))
        self.assertFalse(builder.has_current_local_root_scan_proof(
            staging_id, "local-session", 4,
        ))

    def test_local_root_scan_proof_comparison_details_are_finite_and_diagnostic_only(self):
        builder = self.model_builder
        root = SystemFile("private-root", 4, True)
        root.path_pair_id = "pair-a"
        file_id = ModelFile.build_file_id(root.name, root.path_pair_id)

        absent = builder.local_root_scan_proof_comparison_details(file_id, "private-session", 4)
        self.assertIsNone(builder.local_root_scan_proof_generation(file_id))
        self.assertEqual({
            "entry": "absent", "run": "unknown", "generation": "unknown",
            "builder": "unknown", "expected": "not_checked",
        }, absent)
        self.assertFalse(builder.has_current_local_root_scan_proof(file_id, "private-session", 4))

        proofs = builder._ModelBuilder__local_root_scan_proofs
        proofs[file_id] = ("private-session",)
        self.assertIsNone(builder.local_root_scan_proof_generation(file_id))
        malformed = builder.local_root_scan_proof_comparison_details(file_id, "private-session", 4)
        self.assertEqual("malformed", malformed["entry"])
        self.assertEqual("unknown", malformed["run"])
        self.assertFalse(builder.has_current_local_root_scan_proof(file_id, "private-session", 4))

        proofs.pop(file_id)
        builder.adopt_local_root_scan_sources({file_id: (root, "private-session", 4)})
        self.assertEqual(4, builder.local_root_scan_proof_generation(file_id))
        matched = builder.local_root_scan_proof_comparison_details(
            file_id, "private-session", 4, expected_source=root,
        )
        self.assertEqual({
            "entry": "present", "run": "match", "generation": "match",
            "builder": "match", "expected": "match",
        }, matched)
        self.assertTrue(builder.has_current_local_root_scan_proof(
            file_id, "private-session", 4, expected_source=root,
        ))
        proofs = builder._ModelBuilder__local_root_scan_proofs
        proofs[file_id] = ("private-session", True, root)
        self.assertIsNone(builder.local_root_scan_proof_generation(file_id))
        proofs[file_id] = ("private-session", 2**63, root)
        self.assertIsNone(builder.local_root_scan_proof_generation(file_id))
        proofs[file_id] = (None, 4, root)
        self.assertIsNone(builder.local_root_scan_proof_generation(file_id))
        proofs[file_id] = ("private-session", 4, object())
        self.assertIsNone(builder.local_root_scan_proof_generation(file_id))
        proofs[file_id] = ("private-session", 4, root)
        self.assertEqual("mismatch", builder.local_root_scan_proof_comparison_details(
            file_id, "other-session", 4,
        )["run"])
        self.assertEqual("mismatch", builder.local_root_scan_proof_comparison_details(
            file_id, "private-session", 5,
        )["generation"])

        replacement = SystemFile("private-root", 4, True)
        replacement.path_pair_id = "pair-a"
        builder._ModelBuilder__local_files_by_pair["pair-a"][file_id] = replacement
        stale_source = builder.local_root_scan_proof_comparison_details(file_id, "private-session", 4)
        self.assertEqual("mismatch", stale_source["builder"])
        self.assertFalse(builder.has_current_local_root_scan_proof(file_id, "private-session", 4))
        self.assertEqual("mismatch", builder.local_root_scan_proof_comparison_details(
            file_id, "private-session", 4, expected_source=replacement,
        )["expected"])

    def test_local_source_adoption_trace_emits_root_proof_only_after_binding(self):
        builder = ModelBuilder()
        root = SystemFile("private-root", 4, True)
        root.path_pair_id = "private-pair"
        file_id = ModelFile.build_file_id(root.name, root.path_pair_id)
        session_token = "private-session-token"
        generation = 7
        collector = BreadcrumbTraceCollector(
            lambda: True,
            max_entries=4,
            policy={"default": "off", "rules": {"scan.root_shape": "info"}},
        )
        delegate = collector.create_emitter()

        class ProofCheckingEmitter:
            @staticmethod
            def is_effectively_enabled(category, level="info"):
                return delegate.is_effectively_enabled(category, level)

            @staticmethod
            def record(*args, **kwargs):
                if len(args) >= 3 and args[1] == "local_source_adoption":
                    if args[2].get("phase") == "root_scan_proof_adoption":
                        self.assertTrue(builder.has_current_local_root_scan_proof(
                            file_id, session_token, generation,
                        ))
                    else:
                        self.assertFalse(builder.has_current_local_root_scan_proof(
                            file_id, session_token, generation,
                        ))
                return delegate.record(*args, **kwargs)

        builder.set_stop_resume_trace_breadcrumb(ProofCheckingEmitter())
        builder.adopt_local_root_scan_sources({
            file_id: (root, session_token, generation),
        })

        entries = [
            entry for entry in self.__trace_entries(collector, include_root_decisions=True)
            if entry["message"] == "local_source_adoption"
        ]
        self.assertEqual(2, len(entries))
        details_by_phase = {entry["details"]["phase"]: entry["details"] for entry in entries}
        self.assertFalse(details_by_phase["local_files_set"]["source_generation_known"])
        proof_details = details_by_phase["root_scan_proof_adoption"]
        self.assertTrue(proof_details["source_generation_known"])
        proof_entry = next(entry for entry in entries if entry["details"]["phase"] == "root_scan_proof_adoption")
        self.assertNotIn(session_token, str(proof_entry))
        self.assertNotIn("private-root", str(proof_entry))

    def test_local_source_adoption_trace_preserves_proof_for_fresh_equal_root(self):
        builder = self.model_builder
        root = SystemFile("private-root", 4, True)
        root.path_pair_id = "private-pair"
        root.add_child(SystemFile("private-child.bin", 4, False))
        file_id = ModelFile.build_file_id(root.name, root.path_pair_id)
        session_token = "private-session-token"
        generation = 7
        collector = self.__enable_local_source_adoption_trace()

        builder.adopt_local_root_scan_sources({
            file_id: (root, session_token, generation),
        })
        self.assertTrue(builder.has_current_local_root_scan_proof(
            file_id, session_token, generation,
        ))
        original_entries = [
            entry for entry in self.__trace_entries(collector, include_root_decisions=True)
            if entry["message"] == "local_source_adoption"
        ]
        self.assertEqual(2, len(original_entries))
        cached_model = builder.build_model()
        self.assertFalse(builder.has_changes())

        equal_replacement = SystemFile("private-root", 4, True)
        equal_replacement.path_pair_id = "private-pair"
        equal_replacement.add_child(SystemFile("private-child.bin", 4, False))
        equality_calls = {"root": 0, "descendant": 0}
        original_equality = SystemFile.__eq__

        def count_behavioral_equality(left, right):
            if left is root or left is equal_replacement:
                equality_calls["root"] += 1
            else:
                equality_calls["descendant"] += 1
            return original_equality(left, right)

        with patch.object(SystemFile, "__eq__", new=count_behavioral_equality):
            builder.adopt_local_root_scan_sources({
                file_id: (equal_replacement, session_token, generation),
            })

        # The two root/descendant equality calls belong to the existing source
        # replacement and proof-binding predicates; the diagnostic comparison
        # must add no further recursive equality call.
        self.assertEqual({"root": 2, "descendant": 2}, equality_calls)
        self.assertTrue(builder.has_current_local_root_scan_proof(
            file_id, session_token, generation, expected_source=equal_replacement,
        ))
        self.assertFalse(builder.has_current_local_root_scan_proof(
            file_id, session_token, generation, expected_source=root,
        ))
        self.assertIs(builder.local_source_roots_snapshot()[0], equal_replacement)
        self.assertIs(builder.build_model(), cached_model)
        self.assertFalse(builder.has_changes())
        final_entries = [
            entry for entry in self.__trace_entries(collector, include_root_decisions=True)
            if entry["message"] == "local_source_adoption"
        ]
        self.assertGreaterEqual(len(final_entries), len(original_entries))
        self.assertLessEqual(len(final_entries), 3)
        for entry in final_entries:
            self.assertNotIn(session_token, str(entry))
            self.assertNotIn("private-root", str(entry))
            self.assertLess(len(json.dumps(entry)), 4096)

        # Re-adopting the exact already-bound object leaves proof and cache
        # state alone without rebucketing any unrelated Local roots.
        with patch.object(
                builder,
                "_ModelBuilder__record_local_source_adoption",
                side_effect=AssertionError("same source re-emitted its adoption diagnostic"),
        ), patch.object(
                builder, "set_local_files", side_effect=AssertionError("already-bound sources were rebuilt"),
        ):
            builder.adopt_local_root_scan_sources({
                file_id: (equal_replacement, session_token, generation),
            })
        self.assertTrue(builder.has_current_local_root_scan_proof(
            file_id, session_token, generation, expected_source=equal_replacement,
        ))
        self.assertIs(builder.build_model(), cached_model)
        self.assertFalse(builder.has_changes())

    def test_root_scan_proof_binding_keeps_pairless_source_rebucket(self):
        builder = self.model_builder
        scoped = SystemFile("release", 4, True)
        scoped.path_pair_id = "selected"
        file_id = ModelFile.build_file_id(scoped.name, scoped.path_pair_id)
        legacy = SystemFile(file_id, 8, True)
        builder.set_local_files([legacy, scoped])

        builder.adopt_local_root_scan_sources({file_id: (scoped, "local-session", 1)})

        # A legacy bare name can equal a scoped file ID. Preserve the existing
        # collision resolution when the root proof is checked.
        self.assertEqual((scoped,), builder.local_source_roots_snapshot())
        self.assertTrue(builder.has_current_local_root_scan_proof(
            file_id, "local-session", 1, expected_source=scoped,
        ))

    def test_local_source_adoption_trace_disabled_gate_skips_count_work(self):
        class DisabledEmitter:
            @staticmethod
            def is_effectively_enabled(category, level="info"):
                return False

            @staticmethod
            def record(*args, **kwargs):
                raise AssertionError("disabled local source adoption trace was emitted")

        self.model_builder.set_stop_resume_trace_breadcrumb(DisabledEmitter())
        root = SystemFile("root", 4, True)
        with patch.object(
                self.model_builder,
                "_ModelBuilder__local_source_root_counts",
                side_effect=AssertionError("disabled source count work ran"),
        ):
            self.model_builder.set_local_files([root])

        self.assertEqual(1, len(self.model_builder.local_source_roots_snapshot()))

    def test_local_source_adoption_trace_failure_is_isolated_and_precommit_is_silent(self):
        class FailingEmitter:
            @staticmethod
            def is_effectively_enabled(category, level="info"):
                return category == "scan.root_shape"

            @staticmethod
            def record(*args, **kwargs):
                raise RuntimeError("breadcrumb output exploded")

        root = SystemFile("root", 4, True)
        self.model_builder.set_stop_resume_trace_breadcrumb(FailingEmitter())
        self.model_builder.set_local_files([root])
        self.assertEqual(1, len(self.model_builder.local_source_roots_snapshot()))

        builder = ModelBuilder()
        collector = BreadcrumbTraceCollector(
            lambda: True,
            policy={"default": "off", "rules": {"scan.root_shape": "info"}},
        )
        builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
        with patch.object(
                builder,
                "_ModelBuilder__bucket_files",
                side_effect=RuntimeError("source replacement failed"),
        ), self.assertRaises(RuntimeError):
            builder.set_local_files([root])
        self.assertEqual([], self.__trace_entries(collector, include_root_decisions=True))
        self.assertEqual((), builder.local_source_roots_snapshot())

    def test_mixed_root_trace_reason_change_emits_and_identical_result_dedupes(self):
        remote_root = SystemFile("sample-directory", 20, True)
        remote_root.add_child(SystemFile("remote.bin", 20, False))
        partial_root = SystemFile("sample-directory", 10, True)
        partial_root.add_child(SystemFile("remote.bin", 10, False))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([partial_root])
        collector = self.__enable_mixed_root_trace()

        self.model_builder.build_model()
        first = [
            entry for entry in self.__trace_entries(collector, include_root_decisions=True)
            if entry["message"] == "mixed_root_decision"
        ]
        self.model_builder.request_rebuild()
        self.model_builder.build_model()
        same = [
            entry for entry in self.__trace_entries(collector, include_root_decisions=True)
            if entry["message"] == "mixed_root_decision"
        ]
        self.assertEqual(len(first), len(same))

        self.model_builder.set_local_files([])
        self.model_builder.build_model()
        changed = [
            entry for entry in self.__trace_entries(collector, include_root_decisions=True)
            if entry["message"] == "mixed_root_decision"
        ]
        self.assertEqual(len(first) * 2, len(changed))
        self.assertIn("local_absent", {
            entry["details"]["reason"] for entry in changed[len(first):]
        })

    def test_mixed_root_trace_is_private_and_output_bounded(self):
        remote_root = SystemFile("private-root", 320, True)
        local_root = SystemFile("private-root", 288, True, is_staging=True)
        for index in range(32):
            remote_root.add_child(SystemFile("private-remote-{}.bin".format(index), 10, False))
            local_root.add_child(SystemFile("private-remote-{}.bin".format(index), 9, False, is_staging=True))
        remote_root.path_pair_id = "private-pair"
        local_root.path_pair_id = "private-pair"
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])
        collector = self.__enable_mixed_root_trace()

        self.model_builder.build_model()
        entries = [
            entry for entry in self.__trace_entries(collector, include_root_decisions=True)
            if entry["message"] == "mixed_root_decision"
        ]
        self.assertTrue(entries)
        for entry in entries:
            self.assertIsNone(entry["file_id"])
            self.assertIsNone(entry["path_pair_id"])
            self.assertNotIn("private-root", str(entry))
            self.assertNotIn("private-remote", str(entry))
            self.assertLess(len(json.dumps(entry)), 4096)
            self.assertEqual(
                "model_builder.mixed_root.v1",
                entry["details"]["schema"],
            )
            self.assertEqual(
                {"matched", "missing", "partial", "extra_staging", "collision"},
                set(entry["details"]["counts"]),
            )
            self.assertEqual(32, entry["details"]["counts"]["partial"])

    def test_mixed_root_trace_reports_queued_status_and_recent_transfer_rejections(self):
        def build_with_status(status: LftpJobStatus, with_remote: bool):
            builder = ModelBuilder()
            if with_remote:
                remote_root = SystemFile("queued-root", 20, True)
                remote_root.add_child(SystemFile("queued.bin", 20, False))
                builder.set_remote_files([remote_root])
            builder.set_lftp_statuses([status])
            collector = BreadcrumbTraceCollector(
                lambda: True,
                policy={"default": "off", "rules": {"model.mixed_root": "info"}},
            )
            builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
            builder.build_model()
            return [
                entry for entry in self.__trace_entries(collector, include_root_decisions=True)
                if entry["message"] == "mixed_root_decision"
            ]

        queued_status = LftpJobStatus(
            7,
            LftpJobStatus.Type.MIRROR,
            LftpJobStatus.State.QUEUED,
            "queued-root",
            "",
        )
        queued_entries = build_with_status(queued_status, True)
        queued_promotion = next(
            entry for entry in queued_entries
            if entry["details"]["decision_kind"] == "promotion"
        )
        self.assertEqual("rejected", queued_promotion["details"]["outcome"])
        self.assertEqual("queued_status", queued_promotion["details"]["reason"])

        running_status = LftpJobStatus(
            9,
            LftpJobStatus.Type.MIRROR,
            LftpJobStatus.State.RUNNING,
            "queued-root",
            "",
        )
        running_status.total_transfer_state = LftpJobStatus.TransferState(5, 20, 25, 10, 2)
        running_entries = build_with_status(running_status, True)
        running_promotion = next(
            entry for entry in running_entries
            if entry["details"]["decision_kind"] == "promotion"
        )
        self.assertEqual("rejected", running_promotion["details"]["outcome"])
        self.assertEqual("local_absent", running_promotion["details"]["reason"])

        status_only = LftpJobStatus(
            8,
            LftpJobStatus.Type.PGET,
            LftpJobStatus.State.QUEUED,
            "status-only-root",
            "",
        )
        status_only_entries = build_with_status(status_only, False)
        status_only_promotion = next(
            entry for entry in status_only_entries
            if entry["details"]["decision_kind"] == "promotion"
        )
        self.assertEqual("queued_status", status_only_promotion["details"]["reason"])
        self.assertFalse(status_only_promotion["details"]["presence"]["root"])
        self.assertTrue(status_only_promotion["details"]["presence"]["status"])

        builder = ModelBuilder()
        remote_file = SystemFile("recent-root.bin", 100, False)
        local_file = SystemFile("recent-root.bin", 10, False)
        builder.set_remote_files([remote_file])
        builder.set_local_files([local_file])
        builder._ModelBuilder__recent_live_transfer_snapshots["recent-root.bin"] = \
            _RecentLiveTransferSnapshot(
                root_file_id="recent-root.bin",
                size_local=25,
                percent_local=25,
                speed=10,
                eta=8,
            )
        collector = BreadcrumbTraceCollector(
            lambda: True,
            policy={"default": "off", "rules": {"model.mixed_root": "info"}},
        )
        builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
        builder.build_model()
        recent_promotions = [
            entry for entry in self.__trace_entries(collector, include_root_decisions=True)
            if entry["message"] == "mixed_root_decision" and
            entry["details"]["decision_kind"] == "promotion"
        ]
        self.assertEqual(1, len(recent_promotions))
        self.assertEqual("partial", recent_promotions[0]["details"]["reason"])

        marker_builder = ModelBuilder()
        marker_remote = SystemFile("marker-root", 20, True)
        marker_remote.add_child(SystemFile("marker.bin", 20, False))
        marker_local = SystemFile("marker-root", 10, True)
        marker_local.add_child(SystemFile("marker.bin", 10, False))
        marker_builder.set_remote_files([marker_remote])
        marker_builder.set_local_files([marker_local])
        marker_builder.set_downloaded_files({"marker-root"})
        marker_collector = BreadcrumbTraceCollector(
            lambda: True,
            policy={"default": "off", "rules": {"model.mixed_root": "info"}},
        )
        marker_builder.set_stop_resume_trace_breadcrumb(marker_collector.create_emitter())
        marker_model = marker_builder.build_model()
        marker_root = marker_model.get_file("marker-root")
        self.assertEqual(ModelFile.State.DEFAULT, marker_root.state)
        marker_promotions = [
            entry for entry in self.__trace_entries(marker_collector, include_root_decisions=True)
            if entry["message"] == "mixed_root_decision" and
            entry["details"]["decision_kind"] == "promotion"
        ]
        self.assertEqual(1, len(marker_promotions))
        self.assertEqual("partial", marker_promotions[0]["details"]["reason"])

    def test_mixed_root_trace_counts_unmatched_staging_nodes_and_collisions(self):
        for collision, expected_reason in ((False, "extra_staging"), (True, "unmatched_collision")):
            with self.subTest(collision=collision):
                remote_root = SystemFile("known-root", 10, True)
                remote_root.add_child(SystemFile("known.bin", 10, False))
                local_root = SystemFile("known-root", 10, True)
                local_root.add_child(SystemFile("known.bin", 10, False))
                extra = SystemFile("empty-staging", 0, True, is_staging=True)
                extra.has_staging_collision = collision
                local_root.add_child(extra)
                self.model_builder.set_remote_files([remote_root])
                self.model_builder.set_local_files([local_root])
                collector = self.__enable_mixed_root_trace()

                root = self.model_builder.build_model().get_file("known-root")
                self.assertFalse(root.final_move_pending)
                promotions = [
                    entry for entry in self.__trace_entries(collector, include_root_decisions=True)
                    if entry["message"] == "mixed_root_decision" and
                    entry["details"]["decision_kind"] == "promotion"
                ]
                self.assertEqual(1, len(promotions))
                details = promotions[0]["details"]
                self.assertEqual(expected_reason, details["reason"])
                self.assertEqual(1, details["counts"]["extra_staging"])
                self.assertEqual(1 if collision else 0, details["counts"]["collision"])
                self.model_builder.clear()

    def test_mixed_root_trace_fail_open_preserves_baseline_behavior(self):
        def build(traced: bool):
            builder = ModelBuilder()
            remote_root = SystemFile("failure-root", 20, True)
            remote_root.add_child(SystemFile("failure.bin", 20, False))
            local_root = SystemFile("failure-root", 10, True)
            local_root.add_child(SystemFile("failure.bin", 10, False))
            builder.set_remote_files([remote_root])
            builder.set_local_files([local_root])
            if traced:
                collector = BreadcrumbTraceCollector(
                    lambda: True,
                    policy={"default": "off", "rules": {"model.mixed_root": "info"}},
                )
                builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
            model = builder.build_model()
            root = model.get_file("failure-root")
            return root.state, root.complete_local_coverage

        baseline = build(False)
        diagnostic_failures = (
            "_ModelBuilder__mixed_root_coverage_counts",
            "_ModelBuilder__mixed_root_type_relations",
            "_ModelBuilder__mixed_root_freshness",
            "_ModelBuilder__mixed_root_size_relation",
        )
        for method_name in diagnostic_failures:
            with self.subTest(method=method_name):
                builder = ModelBuilder()
                remote_root = SystemFile("failure-root", 20, True)
                remote_root.add_child(SystemFile("failure.bin", 20, False))
                local_root = SystemFile("failure-root", 10, True)
                local_root.add_child(SystemFile("failure.bin", 10, False))
                builder.set_remote_files([remote_root])
                builder.set_local_files([local_root])
                collector = BreadcrumbTraceCollector(
                    lambda: True,
                    policy={"default": "off", "rules": {"model.mixed_root": "info"}},
                )
                builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
                with patch.object(
                        builder,
                        method_name,
                        side_effect=RuntimeError("diagnostic input exploded"),
                ):
                    model = builder.build_model()
                root = model.get_file("failure-root")
                self.assertEqual(baseline, (root.state, root.complete_local_coverage))

        with self.subTest(kind="correlation"):
            builder = ModelBuilder()
            remote_root = SystemFile("failure-root", 20, True)
            remote_root.add_child(SystemFile("failure.bin", 20, False))
            local_root = SystemFile("failure-root", 10, True)
            local_root.add_child(SystemFile("failure.bin", 10, False))
            builder.set_remote_files([remote_root])
            builder.set_local_files([local_root])
            collector = BreadcrumbTraceCollector(
                lambda: True,
                policy={"default": "off", "rules": {"model.mixed_root": "info"}},
            )
            builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
            with patch(
                    "controller.model_builder.opaque_trace_correlation",
                    side_effect=RuntimeError("correlation input exploded"),
            ):
                model = builder.build_model()
            root = model.get_file("failure-root")
            self.assertEqual(baseline, (root.state, root.complete_local_coverage))

        class FailingEmitter:
            @staticmethod
            def is_effectively_enabled(category, level="info"):
                return category == "model.mixed_root"

            @staticmethod
            def record(*args, **kwargs):
                raise RuntimeError("breadcrumb output exploded")

        with self.subTest(kind="record"):
            builder = ModelBuilder()
            remote_root = SystemFile("failure-root", 20, True)
            remote_root.add_child(SystemFile("failure.bin", 20, False))
            local_root = SystemFile("failure-root", 10, True)
            local_root.add_child(SystemFile("failure.bin", 10, False))
            builder.set_remote_files([remote_root])
            builder.set_local_files([local_root])
            builder.set_stop_resume_trace_breadcrumb(FailingEmitter())
            model = builder.build_model()
            root = model.get_file("failure-root")
            self.assertEqual(baseline, (root.state, root.complete_local_coverage))

    def test_persist_trace_verbosity_gate_skips_signature_and_correlation_work(self):
        class VerbosityGate:
            def is_effectively_enabled(self, category, level="info"):
                return category == "lifecycle.persist" and level == "debug"

            def record(self, *args, **kwargs):
                raise AssertionError("disabled persistence breadcrumb was emitted")

        self.model_builder.set_stop_resume_trace_breadcrumb(VerbosityGate())
        with patch(
                "controller.model_builder.json.dumps",
                side_effect=AssertionError("disabled persistence signature was built"),
        ), patch(
                "controller.model_builder.opaque_trace_correlation",
                side_effect=AssertionError("disabled persistence correlation was built"),
        ):
            self.model_builder._ModelBuilder__record_lifecycle_persist_breadcrumb_for_file_id(
                "persist_authority_before", "opaque-file-id", {"state": "default"},
            )

    def test_root_default_trace_preserves_legacy_default_behavior(self):
        remote_root = SystemFile("sample-directory", 20, True)
        remote_root.add_child(SystemFile("remote.bin", 20, False))
        local_root = SystemFile("sample-directory", 10, True)
        local_root.add_child(SystemFile("remote.bin", 10, False))
        self.model_builder.set_remote_files([remote_root])
        self.model_builder.set_local_files([local_root])

        model = self.model_builder.build_model()
        root = model.get_file("sample-directory")

        self.assertEqual(ModelFile.State.DEFAULT, root.state)
        self.assertFalse(root.complete_local_coverage)
        self.assertEqual(20, root.remote_size)
        self.assertEqual(10, root.local_size)

    def test_trace_captures_all_active_files_with_canonical_ids(self):
        file_name = "verifier-stop-regression-1g.bin"
        remote_file = SystemFile(file_name, 1073741824, False)
        local_file = SystemFile(file_name, 1067800592, False)
        active_file = SystemFile(file_name, 1067800592, False)
        running_status = LftpJobStatus(7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
        running_status.total_transfer_state = LftpJobStatus.TransferState(1044601281, 1073741824, 97, 50, 15)

        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        self.model_builder.set_active_files([active_file])
        self.model_builder.set_lftp_statuses([running_status])
        collector = self.__enable_trace()
        self.model_builder.begin_stop_resume_trace_cycle(3)
        model = self.model_builder.build_model()
        self.model_builder.finish_stop_resume_trace_cycle(model, True)
        all_entries = self.__trace_entries(collector)
        self.assertNotIn("C:\\seedsync", str(all_entries))
        cycle_prefix = "stop-resume:" + file_name + ":3"
        entries = [entry for entry in all_entries if entry["corr_id"].startswith(cycle_prefix)]
        self.assertTrue(entries)
        self.assertEqual({file_name}, {entry["file_id"] for entry in entries})
        self.assertTrue(entries[0]["corr_id"].startswith("stop-resume:" + file_name + ":3"))
        details = entries[0]["details"]
        for key in (
            "model_source",
            "update_context",
            "recent_snapshot_present",
            "retained_snapshot_present",
            "raw_lftp_status",
            "matched_local",
            "local_data_role",
            "local_size_apparent",
            "local_size_allocated",
            "presence",
            "arbitration_source",
            "final_model",
            "context",
        ):
            self.assertIn(key, details)
        self.assertEqual({"present": True, "is_staging": True}, details["matched_local"])
        self.assertNotIn("C:\\seedsync", str(all_entries))
        self.assertNotIn("command", str(all_entries).lower())

    def test_trace_boundary_details_omit_local_paths(self):
        file_name = "verifier-stop-regression-allocated.bin"
        remote_file = SystemFile(file_name, 1000, False)
        local_file = SystemFile(file_name, 250, False, is_staging=True)
        running_status = LftpJobStatus(7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
        running_status.total_transfer_state = LftpJobStatus.TransferState(250, 1000, 25, 50, 15)

        local_root_path = os.path.join("C:\\seedsync", "local")
        staging_root_path = os.path.join("C:\\seedsync", "local", "incomplete")
        selected_local_path = os.path.join(staging_root_path, file_name)
        self.model_builder.set_local_root_paths(
            {None: local_root_path},
            {None: staging_root_path}
        )
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        self.model_builder.set_lftp_statuses([running_status])
        collector = self.__enable_trace()
        self.model_builder.begin_stop_resume_trace_cycle(4)
        model = self.model_builder.build_model()
        self.model_builder.finish_stop_resume_trace_cycle(model, True)
        all_entries = self.__trace_entries(collector)
        self.assertTrue(all_entries)
        for private_value in ("C:\\seedsync", "local_base_dir_path", "remote_base_dir_path"):
            self.assertNotIn(private_value, str(all_entries))
        cycle_prefix = "stop-resume:" + file_name + ":4"
        entries = [entry for entry in all_entries if entry["corr_id"].startswith(cycle_prefix)]
        self.assertEqual(1, len(entries))
        details = entries[0]["details"]
        self.assertNotIn("C:\\seedsync", str(details))
        self.assertNotIn("local_base_dir_path", str(details))
        self.assertNotIn("remote_base_dir_path", str(details))

    def test_set_local_root_paths_invalidates_cached_model_when_paths_change(self):
        remote_file = SystemFile("a", 1000, False)
        self.model_builder.set_remote_files([remote_file])

        self.assertTrue(self.model_builder.has_changes())
        self.model_builder.build_model()
        self.assertFalse(self.model_builder.has_changes())

        self.model_builder.set_local_root_paths(
            {None: os.path.join("C:\\seedsync", "local")},
            {None: os.path.join("C:\\seedsync", "local", "incomplete")}
        )

        self.assertTrue(self.model_builder.has_changes())

    def test_trace_duplicate_basenames_remain_path_pair_isolated(self):
        remote_file = SystemFile("backup.zip", 1000, False)
        remote_file.path_pair_id = "homeserver"
        remote_file.path_pair_name = "Home Server"
        local_file = SystemFile("backup.zip", 250, False)
        local_file.path_pair_id = "homeserver"
        local_file.path_pair_name = "Home Server"
        running_status = LftpJobStatus(7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "backup.zip", "")
        running_status.path_pair_id = "homeserver"
        running_status.path_pair_name = "Home Server"
        running_status.total_transfer_state = LftpJobStatus.TransferState(250, 1000, 25, 50, 15)

        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        self.model_builder.set_lftp_statuses([running_status])
        second_remote = SystemFile("backup.zip", 900, False)
        second_remote.path_pair_id = "laptop"
        second_status = LftpJobStatus(8, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "backup.zip", "")
        second_status.path_pair_id = "laptop"
        second_status.total_transfer_state = LftpJobStatus.TransferState(100, 900, 11, 20, 40)
        collector = self.__enable_trace()
        self.model_builder.set_remote_files([remote_file, second_remote])
        self.model_builder.set_lftp_statuses([running_status, second_status])
        self.model_builder.begin_stop_resume_trace_cycle(4)
        model = self.model_builder.build_model()
        self.model_builder.finish_stop_resume_trace_cycle(model, True)
        entries = self.__trace_entries(collector)
        expected_ids = {
            ModelFile.build_file_id("backup.zip", "homeserver"),
            ModelFile.build_file_id("backup.zip", "laptop"),
        }
        arbitration_entries = [
            entry for entry in entries if entry["message"] == "stop_resume_trace"
        ]
        self.assertEqual(expected_ids, {entry["file_id"] for entry in arbitration_entries})
        self.assertEqual(expected_ids, set(model.get_file_ids()))

    def test_trace_changed_context_is_retained_and_unchanged_cycles_coalesce(self):
        remote_file = SystemFile("a", 1000, False)
        local_file = SystemFile("a", 100, False, is_staging=True)
        collector = self.__enable_trace()

        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots["a"] = _RecentLiveTransferSnapshot(
            root_file_id="a",
            size_local=250,
            percent_local=25,
            speed=50,
            eta=15
        )
        self.model_builder.begin_stop_resume_trace_cycle(6)

        recent_model = self.model_builder.build_model()
        self.model_builder.finish_stop_resume_trace_cycle(recent_model, True)
        first_count = len([
            entry for entry in self.__trace_entries(collector)
            if entry["message"] == "stop_resume_trace"
        ])
        self.assertEqual(1, first_count)
        self.model_builder.begin_stop_resume_trace_cycle(7)
        self.model_builder.finish_stop_resume_trace_cycle(recent_model, False)
        self.assertEqual(first_count + 1, len([
            entry for entry in self.__trace_entries(collector)
            if entry["message"] == "stop_resume_trace"
        ]))
        self.model_builder.begin_stop_resume_trace_cycle(8)
        self.model_builder.finish_stop_resume_trace_cycle(recent_model, False)
        self.assertEqual(first_count + 1, len([
            entry for entry in self.__trace_entries(collector)
            if entry["message"] == "stop_resume_trace"
        ]))
        self.model_builder.begin_stop_resume_trace_cycle(9)
        self.model_builder.set_stop_resume_trace_cycle_context({"lftp_status_source": "fresh_healthy"})
        self.model_builder.finish_stop_resume_trace_cycle(recent_model, False)
        self.assertEqual(first_count + 2, len([
            entry for entry in self.__trace_entries(collector)
            if entry["message"] == "stop_resume_trace"
        ]))

    def test_no_rebuild_trace_queries_only_runtime_candidates(self):
        remote_files = [SystemFile("idle-{}.bin".format(index), 1000, False) for index in range(500)]
        active_file = SystemFile("active.bin", 1000, False)
        remote_files.append(active_file)
        status = LftpJobStatus(7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "")
        status.total_transfer_state = LftpJobStatus.TransferState(250, 1000, 25, 50, 15)
        collector = self.__enable_trace()
        self.model_builder.set_remote_files(remote_files)
        self.model_builder.set_lftp_statuses([status])
        self.model_builder.begin_stop_resume_trace_cycle(40)
        model = self.model_builder.build_model()
        def trace_count():
            deadline = time.monotonic() + 2.0
            while True:
                # The in-memory collector drains its feeder on snapshot reads.
                entries = self.__trace_entries(collector)
                if collector.wait_for_ingress(0):
                    return len(entries)
                self.assertLess(time.monotonic(), deadline, "breadcrumb ingress did not drain")

        initial_count = trace_count()
        model_proxy = MagicMock(wraps=model)
        model_proxy.get_file_ids.side_effect = AssertionError("full model walk is forbidden")

        self.model_builder.begin_stop_resume_trace_cycle(41)
        self.model_builder.finish_stop_resume_trace_cycle(model_proxy, False)

        model_proxy.get_file_ids.assert_not_called()
        model_proxy.get_file.assert_called_once_with("active.bin")
        self.assertEqual(initial_count + 1, trace_count())

    def test_trace_alternating_events_keep_unchanged_arbitration_coalesced(self):
        remote_file = SystemFile("interleave.bin", 1000, False)
        local_file = SystemFile("interleave.bin", 100, False)
        status = LftpJobStatus(7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "interleave.bin", "")
        status.total_transfer_state = LftpJobStatus.TransferState(100, 1000, 10, 25, 30)
        collector = self.__enable_trace()
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        self.model_builder.set_lftp_statuses([status])

        self.model_builder.begin_stop_resume_trace_cycle(20)
        model = self.model_builder.build_model()
        self.model_builder.finish_stop_resume_trace_cycle(model, True)
        self.assertEqual(1, len([
            entry for entry in self.__trace_entries(collector)
            if entry["message"] == "stop_resume_trace"
        ]))

        self.model_builder.begin_stop_resume_trace_cycle(21)
        self.model_builder.finish_stop_resume_trace_cycle(model, False)
        self.assertEqual(2, len([
            entry for entry in self.__trace_entries(collector)
            if entry["message"] == "stop_resume_trace"
        ]))

        self.model_builder.begin_stop_resume_trace_cycle(22)
        self.model_builder.request_rebuild()
        rebuilt_model = self.model_builder.build_model()
        self.model_builder.finish_stop_resume_trace_cycle(rebuilt_model, True)
        self.assertEqual(2, len([
            entry for entry in self.__trace_entries(collector)
            if entry["message"] == "stop_resume_trace"
        ]))

    def test_trace_signature_cache_is_bounded_and_clearable(self):
        collector = self.__enable_trace()
        self.model_builder.begin_stop_resume_trace_cycle(30)
        cache_limit = self.model_builder._ModelBuilder__STOP_RESUME_TRACE_SIGNATURE_CACHE_SIZE
        for index in range(cache_limit + 32):
            self.model_builder._ModelBuilder__trace_cycle_event(
                "arbitration",
                {
                    "file_id": "churn-{}".format(index),
                    "model_source": "rebuilt",
                },
            )

        cache = self.model_builder._ModelBuilder__stop_resume_trace_last_signatures
        self.assertEqual(cache_limit, len(cache))
        self.assertNotIn(("churn-0", "arbitration"), cache)
        self.assertIn(("churn-{}".format(cache_limit + 31), "arbitration"), cache)
        self.assertTrue(self.__trace_entries(collector))
        self.model_builder.clear()
        self.assertEqual(0, len(self.model_builder._ModelBuilder__stop_resume_trace_last_signatures))

    def test_trace_metadata_uses_canonical_path_pair_identity(self):
        remote_file = SystemFile("backup.zip", 1000, False)
        remote_file.path_pair_id = "homeserver"
        running_status = LftpJobStatus(7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "backup.zip", "")
        running_status.path_pair_id = "homeserver"
        running_status.total_transfer_state = LftpJobStatus.TransferState(250, 1000, 25, 50, 15)
        qualified_file_id = ModelFile.build_file_id("backup.zip", "homeserver")

        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_lftp_statuses([running_status])
        collector = self.__enable_trace()
        self.model_builder.begin_stop_resume_trace_cycle(5)
        model = self.model_builder.build_model()
        self.model_builder.finish_stop_resume_trace_cycle(model, True)
        metadata = self.model_builder.stop_resume_trace_metadata_for_file(model.get_file(qualified_file_id))
        self.assertEqual(qualified_file_id, metadata["file_id"])
        self.assertIn(qualified_file_id, metadata["corr_id"])
        self.assertTrue(self.__trace_entries(collector))

    def test_target_archive_trace_logs_selected_file_arbitration(self):
        file_name = "archive.zip"
        remote_file = SystemFile(file_name, 1000, False)
        local_file = SystemFile(file_name, 250, False, is_staging=True)
        running_status = LftpJobStatus(7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
        running_status.total_transfer_state = LftpJobStatus.TransferState(250, 1000, 25, 50, 15)

        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_local_files([local_file])
        self.model_builder.set_lftp_statuses([running_status])
        self.model_builder._ModelBuilder__archive_trace.selector = file_name

        trace_logger = self.model_builder._ModelBuilder__archive_trace.logger
        with patch.object(trace_logger, "info") as trace_info:
            self.model_builder.build_model()

        self.assertEqual(1, trace_info.call_count)
        payload = json.loads(trace_info.call_args[0][1])
        self.assertEqual("arbitration", payload["event"])
        self.assertEqual(file_name, payload["resolved_identity"]["file_id"])
        self.assertEqual("live_transfer", payload["source_kind"])
        self.assertFalse(payload["markers"]["downloaded"])

    def test_target_archive_trace_accepts_configured_root_id_without_hiding_other_roots(self):
        target = SystemFile("archive.zip", 1000, False)
        target.path_pair_id = "pair-a"
        unrelated = SystemFile("unrelated.bin", 50, False)
        unrelated.path_pair_id = "pair-b"
        self.model_builder.set_remote_files([target, unrelated])
        target_id = ModelFile.build_file_id("archive.zip", "pair-a")
        unrelated_id = ModelFile.build_file_id("unrelated.bin", "pair-b")
        self.model_builder._ModelBuilder__archive_trace.selector = target_id
        trace_logger = self.model_builder._ModelBuilder__archive_trace.logger

        with patch.object(trace_logger, "info") as trace_info:
            model = self.model_builder.build_model()

        self.assertEqual({target_id, unrelated_id}, model.get_file_ids())
        self.assertEqual(1, trace_info.call_count)
        payload = json.loads(trace_info.call_args[0][1])
        self.assertEqual(target_id, payload["resolved_identity"]["file_id"])

    def test_target_archive_trace_failure_does_not_change_built_model_rows(self):
        def build(*, failure):
            builder = ModelBuilder()
            target = SystemFile("archive.zip", 1000, False)
            target.path_pair_id = "pair-a"
            unrelated = SystemFile("unrelated.bin", 50, False)
            unrelated.path_pair_id = "pair-b"
            builder.set_remote_files([target, unrelated])
            builder._ModelBuilder__archive_trace.selector = json.dumps(["pair-other", "archive.zip"])
            trace_logger = builder._ModelBuilder__archive_trace.logger
            if failure == "decoder":
                with patch.object(
                        builder._ModelBuilder__archive_trace, "_selector_name",
                        side_effect=RuntimeError("diagnostic decoder"),
                ) as decode:
                    model = builder.build_model()
                    decode.assert_called()
                    return model
            with patch.object(
                    trace_logger, "info", side_effect=RuntimeError("diagnostic logger"),
            ) as trace_info:
                model = builder.build_model()
                trace_info.assert_called()
                return model

        baseline_builder = ModelBuilder()
        baseline_target = SystemFile("archive.zip", 1000, False)
        baseline_target.path_pair_id = "pair-a"
        baseline_unrelated = SystemFile("unrelated.bin", 50, False)
        baseline_unrelated.path_pair_id = "pair-b"
        baseline_builder.set_remote_files([baseline_target, baseline_unrelated])
        baseline = baseline_builder.build_model()
        baseline_rows = {
            file_id: (baseline.get_file(file_id).remote_present, baseline.get_file(file_id).remote_size)
            for file_id in baseline.get_file_ids()
        }
        for failure in ("decoder", "logger"):
            with self.subTest(failure=failure):
                model = build(failure=failure)
                self.assertEqual(baseline.get_file_ids(), model.get_file_ids())
                self.assertEqual(baseline_rows, {
                    file_id: (model.get_file(file_id).remote_present, model.get_file(file_id).remote_size)
                    for file_id in model.get_file_ids()
                })

    def test_target_archive_trace_default_off_does_not_call_logger(self):
        remote = SystemFile("idle.bin", 10, False)
        remote.path_pair_id = "pair-a"
        self.model_builder.set_remote_files([remote])
        trace_logger = self.model_builder._ModelBuilder__archive_trace.logger
        with patch.object(trace_logger, "info") as trace_info:
            model = self.model_builder.build_model()
        self.assertEqual({ModelFile.build_file_id("idle.bin", "pair-a")}, model.get_file_ids())
        trace_info.assert_not_called()

    def test_inactive_unrelated_files_are_not_traced(self):
        collector = self.__enable_trace()
        self.model_builder.set_remote_files([
            SystemFile("active.bin", 1000, False),
            SystemFile("idle.bin", 1000, False),
        ])
        status = LftpJobStatus(7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "active.bin", "")
        status.total_transfer_state = LftpJobStatus.TransferState(250, 1000, 25, 50, 15)
        self.model_builder.set_lftp_statuses([status])
        self.model_builder.begin_stop_resume_trace_cycle(10)
        model = self.model_builder.build_model()
        self.model_builder.finish_stop_resume_trace_cycle(model, True)
        entries = self.__trace_entries(collector)
        self.assertEqual({"active.bin"}, {
            entry["file_id"] for entry in entries if entry["file_id"] is not None
        })
        self.__assert_generic_lifecycle_trace_is_private(entries, "active.bin")

    def test_selected_folder_child_trace_reuses_the_rendered_identity(self):
        root = SystemFile("folder", 0, True)
        root.path_pair_id = "pair-a"
        nested = SystemFile("nested", 0, True)
        nested.add_child(SystemFile("selected.bin", 1000))
        nested.add_child(SystemFile("peer.bin", 1000))
        root.add_child(nested)
        root_id = ModelFile.build_file_id("folder", "pair-a")
        child_id = ModelFile.build_file_id(os.path.join("folder", "nested", "selected.bin"), "pair-a")
        status = LftpJobStatus(7, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "folder", "")
        status.path_pair_id = "pair-a"
        collector = self.__enable_trace()
        self.model_builder.set_remote_files([root])
        self.model_builder.set_stopped_files({child_id})
        self.model_builder.set_lftp_statuses([status])
        self.model_builder.begin_stop_resume_trace_cycle(10)
        rebuilds = []
        get_file_id = ModelFile.file_id.fget

        def observe_file_id(file):
            caller = sys._getframe(1).f_code.co_name
            if file.name == "selected.bin" and caller in ("__is_relevant_trace_file", "__trace_target_arbitration"):
                rebuilds.append(caller)
            return get_file_id(file)

        with patch.object(ModelFile, "file_id", property(observe_file_id)):
            self.model_builder.build_model()

        arbitration = [entry for entry in self.__trace_entries(collector)
                       if entry["message"] == "stop_resume_trace" and entry["details"]["event"] == "arbitration"]
        child = next(entry for entry in arbitration if entry["file_id"] == child_id)
        self.assertEqual(root_id, child["details"]["resolved_identity"]["root_file_id"])
        self.assertEqual("pair-a", child["details"]["resolved_identity"]["path_pair_id"])
        self.assertEqual([], rebuilds)

    def test_live_status_remains_relevant_after_terminal_reconciliation(self):
        remote_file = SystemFile("done.bin", 100, False)
        local_file = SystemFile("done.bin", 100, False)
        idle_active_scan_file = SystemFile("idle.bin", 100, False)
        status = LftpJobStatus(7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "done.bin", "")
        status.total_transfer_state = LftpJobStatus.TransferState(100, 100, 100, 0, 0)
        collector = self.__enable_trace()
        self.model_builder.set_remote_files([remote_file, idle_active_scan_file])
        self.model_builder.set_local_files([local_file])
        self.model_builder.set_active_files([idle_active_scan_file])
        self.model_builder.set_lftp_statuses([status])
        self.model_builder.begin_stop_resume_trace_cycle(13)
        model = self.model_builder.build_model()

        self.assertEqual(ModelFile.State.DOWNLOADED, model.get_file("done.bin").state)
        self.assertIsNotNone(self.model_builder.stop_resume_trace_metadata_for_file(model.get_file("done.bin")))
        self.assertIsNone(self.model_builder.stop_resume_trace_metadata_for_file(model.get_file("idle.bin")))
        entries = self.__trace_entries(collector)
        self.assertEqual({"done.bin"}, {
            entry["file_id"] for entry in entries if entry["file_id"] is not None
        })
        self.__assert_generic_lifecycle_trace_is_private(entries, "done.bin")

    def test_disabled_to_enabled_hot_toggle_captures_without_restart(self):
        collector = self.__enable_trace(False)
        remote_file = SystemFile("hot.bin", 1000, False)
        status = LftpJobStatus(7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "hot.bin", "")
        status.total_transfer_state = LftpJobStatus.TransferState(250, 1000, 25, 50, 15)
        self.model_builder.set_remote_files([remote_file])
        self.model_builder.set_lftp_statuses([status])
        self.model_builder.begin_stop_resume_trace_cycle(11)
        model = self.model_builder.build_model()
        self.model_builder.finish_stop_resume_trace_cycle(model, True)
        self.assertEqual([], self.__trace_entries(collector))
        self.__trace_enabled[0] = True
        collector.sync_enabled_state()
        self.model_builder.begin_stop_resume_trace_cycle(12)
        self.model_builder.request_rebuild()
        model = self.model_builder.build_model()
        self.model_builder.finish_stop_resume_trace_cycle(model, True)
        self.assertTrue(self.__trace_entries(collector))

    def test_global_lifecycle_persist_trace_is_hot_gated_private_and_bounded(self):
        """Downloaded/final-move lifecycle evidence needs no scenario selector."""
        subject_name = "private-lifecycle-subject.bin"
        collector = self.__enable_trace(False)
        remote_file = SystemFile(subject_name, 100, False)
        self.model_builder.set_remote_files([remote_file])
        subject_id = ModelFile.build_file_id(subject_name, None)
        self.model_builder.set_downloaded_files({subject_id})

        self.model_builder.build_model()
        self.assertEqual([], self.__trace_entries(collector))

        self.__trace_enabled[0] = True
        collector.sync_enabled_state()
        self.model_builder.request_rebuild()
        candidate = self.model_builder.build_model()
        subject_ids = self.model_builder.record_lifecycle_candidate_publication(candidate, "full_build")
        self.model_builder.record_lifecycle_live_publication(
            candidate, candidate, subject_ids, "full_build", "full_model_adopted",
        )
        entries = self.__trace_entries(collector)
        lifecycle_messages = [
            "persist_authority_before",
            "persist_authority_after",
            "model_candidate",
            "model_live_publication",
        ]
        lifecycle_entries = [
            entry for entry in entries if entry["message"] in lifecycle_messages
        ]
        self.assertEqual(lifecycle_messages, [entry["message"] for entry in lifecycle_entries])
        before = next(entry for entry in entries if entry["message"] == "persist_authority_before")
        after = next(entry for entry in entries if entry["message"] == "persist_authority_after")
        self.assertEqual("default", before["details"]["pre_state"])
        self.assertEqual("deleted", after["details"]["state_category"])
        self.assertEqual("full_model_adopted", next(
            entry for entry in entries if entry["message"] == "model_live_publication"
        )["details"]["adoption_kind"])
        self.assertTrue(all(entry["corr_id"] and entry["file_id"] is None for entry in entries))
        self.assertNotIn(subject_name, str(entries))
        self.assertNotIn(subject_id, str(entries))

        self.model_builder.request_rebuild()
        self.model_builder.build_model()
        self.assertEqual(
            len(lifecycle_entries),
            sum(entry["message"] in lifecycle_messages for entry in self.__trace_entries(collector)),
        )

        # A fresh global enable clears the process-local dedupe window while
        # retaining the collector's independent bounded retention contract.
        self.model_builder.set_stop_resume_trace_breadcrumb(None)
        # Keep this retention assertion scoped to lifecycle and Queue records;
        # scan-authority witness records have separate tests.
        self.model_builder.set_downloaded_files({subject_id})
        self.model_builder.set_local_files([SystemFile(subject_name, 100, False)])
        self.model_builder.request_rebuild()
        self.model_builder.build_model()
        bounded = BreadcrumbTraceCollector(
            lambda: True,
            max_entries=2,
            policy={"default": "off", "rules": {"lifecycle.persist": "info", "queue.exclusion": "info"}},
        )
        self.model_builder.set_stop_resume_trace_breadcrumb(bounded)
        self.model_builder.request_rebuild()
        candidate = self.model_builder.build_model()
        subject_ids = self.model_builder.record_lifecycle_candidate_publication(candidate, "full_build")
        self.model_builder.record_lifecycle_live_publication(
            candidate, candidate, subject_ids, "full_build", "full_model_adopted",
        )
        bounded_entries = self.__trace_entries(bounded, include_root_decisions=True)
        self.assertEqual(2, len(bounded_entries))
        self.assertEqual(["root_default_decision", "model_live_publication"], [
            entry["message"] for entry in bounded_entries
        ])
        root_entry = bounded_entries[0]
        self.assertTrue(root_entry["details"]["lifecycle"]["marker_present"])
        self.assertTrue(root_entry["details"]["lifecycle"]["move_failed"] is False)

        self.model_builder.set_downloaded_files({subject_id})
        empty_candidate = Model()
        missing_subject_ids = self.model_builder.record_lifecycle_candidate_publication(
            empty_candidate, "full_build",
        )
        self.assertEqual({subject_id}, missing_subject_ids)
        missing_entry = self.__trace_entries(bounded)[-1]
        self.assertEqual("model_candidate", missing_entry["message"])
        self.assertEqual("absent", missing_entry["details"]["candidate_state"])
        self.assertNotIn(subject_name, str(missing_entry))
        self.assertNotIn(subject_id, str(missing_entry))

    def test_completion_arbitration_trace_is_gated_opaque_and_bounded(self):
        subject_id = ModelFile.build_file_id("completion-subject.bin", None)
        collector = self.__enable_trace(False)
        self.model_builder.record_lifecycle_completion_arbitration(subject_id, "completed", True)
        self.assertEqual([], self.__trace_entries(collector))

        self.__trace_enabled[0] = True
        collector.sync_enabled_state()
        running = LftpJobStatus(
            7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING,
            subject_id, "",
        )
        self.model_builder.set_lftp_statuses([running])
        self.model_builder.record_lifecycle_completion_arbitration(subject_id, "completed", True)
        self.model_builder.set_lftp_statuses([])
        self.model_builder.set_downloaded_files({subject_id})
        self.model_builder.record_lifecycle_completion_arbitration(subject_id, "already_completed", False)

        entries = [
            entry for entry in self.__trace_entries(collector)
            if entry["message"] == "completion_finalized_arbitration"
        ]
        self.assertEqual(2, len(entries))
        self.assertNotIn(subject_id, str(entries))
        self.assertTrue(all(entry["corr_id"] and entry["file_id"] is None for entry in entries))
        self.assertEqual("completed", entries[0]["details"]["completion_outcome"])
        self.assertEqual("unresolved", entries[0]["details"]["arbitration_source"])
        self.assertEqual("running", entries[0]["details"]["direct_child_status_observed"])
        self.assertFalse(entries[0]["details"]["snapshot_candidate_present"])
        self.assertTrue(entries[0]["details"]["current_process_final_publication"])
        self.assertEqual("already_completed", entries[1]["details"]["completion_outcome"])
        self.assertEqual("unresolved", entries[1]["details"]["arbitration_source"])
        self.assertEqual("absent", entries[1]["details"]["direct_child_status_observed"])
        self.assertTrue(entries[1]["details"]["downloaded_marker_present"])
        self.assertFalse(entries[1]["details"]["current_process_final_publication"])

    def test_completion_arbitration_trace_reports_bounded_recent_snapshot_age(self):
        collector = self.__enable_trace()
        subject_id = ModelFile.build_file_id("snapshot-completion.bin", None)
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots[subject_id] = _RecentLiveTransferSnapshot(
            root_file_id=subject_id,
            size_local=5,
            percent_local=5,
            speed=1,
            eta=1,
            updated_at_ns=time.monotonic_ns() - (60 * 1_000_000_000),
        )
        self.model_builder.record_lifecycle_completion_arbitration(subject_id, "completed", True)
        entry = next(
            item for item in self.__trace_entries(collector)
            if item["message"] == "completion_finalized_arbitration"
        )
        self.assertEqual("unresolved", entry["details"]["arbitration_source"])
        self.assertTrue(entry["details"]["snapshot_candidate_present"])
        self.assertGreaterEqual(entry["details"]["snapshot_age_ms"], 0)
        self.assertLessEqual(entry["details"]["snapshot_age_ms"], 2_147_483_647)

    def test_completion_arbitration_trace_reports_unambiguous_root_alias_snapshot(self):
        collector = self.__enable_trace()
        root = SystemFile("alias-root", 10, True)
        root.path_pair_id = "pair-a"
        self.model_builder.set_remote_files([root])
        self.model_builder._ModelBuilder__recent_live_transfer_snapshots["alias-root"] = _RecentLiveTransferSnapshot(
            root_file_id="alias-root",
            size_local=5,
            percent_local=50,
            speed=1,
            eta=1,
            updated_at_ns=time.monotonic_ns(),
        )
        subject_id = ModelFile.build_file_id("alias-root", "pair-a")

        self.model_builder.record_lifecycle_completion_arbitration(subject_id, "completed", True)

        entry = next(
            item for item in self.__trace_entries(collector)
            if item["message"] == "completion_finalized_arbitration"
        )
        self.assertEqual("unresolved", entry["details"]["arbitration_source"])
        self.assertTrue(entry["details"]["snapshot_candidate_present"])

    def test_completion_arbitration_trace_detects_active_child_under_running_root_status(self):
        collector = self.__enable_trace()
        root = SystemFile("release", 10, True)
        root.path_pair_id = "pair-a"
        nested = SystemFile("nested", 10, True)
        nested.add_child(SystemFile("child.bin", 10, False))
        root.add_child(nested)
        self.model_builder.set_remote_files([root])

        status = LftpJobStatus(
            7, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING,
            "release", "",
        )
        status.path_pair_id = "pair-a"
        status.total_transfer_state = LftpJobStatus.TransferState(5, 10, 50, 1, 1)
        status.add_active_file_transfer_state(
            "nested/child.bin", LftpJobStatus.TransferState(5, 10, 50, 1, 1),
        )
        self.model_builder.set_lftp_statuses([status])
        child_id = ModelFile.build_file_id(
            os.path.join("release", "nested", "child.bin"), "pair-a",
        )

        self.model_builder.record_lifecycle_completion_arbitration(child_id, "completed", True)

        entry = next(
            item for item in self.__trace_entries(collector)
            if item["message"] == "completion_finalized_arbitration"
        )
        self.assertEqual("unresolved", entry["details"]["arbitration_source"])
        self.assertTrue(entry["details"]["root_status_observed"])
        self.assertEqual("running", entry["details"]["root_status_state"])
        self.assertTrue(entry["details"]["root_status_active_child_match"])
        self.assertEqual("running", entry["details"]["root_status_active_child_state"])

    def test_completion_arbitration_trace_isolates_emitter_failure(self):
        class FailingEmitter:
            @staticmethod
            def is_effectively_enabled(category, level="info"):
                return category == "lifecycle.persist" and level == "info"

            @staticmethod
            def record(*args, **kwargs):
                raise RuntimeError("completion diagnostic failure")

        self.model_builder.set_stop_resume_trace_breadcrumb(FailingEmitter())
        self.model_builder.record_lifecycle_completion_arbitration(
            "opaque-file-id", "completed", True,
        )

    def test_stable_downloaded_model_requires_explicit_lifecycle_marker_for_persist_trace(self):
        collector = self.__enable_trace()
        remote_files = [
            SystemFile("stable-{}.bin".format(index), 100, False)
            for index in range(256)
        ]
        local_files = [
            SystemFile("stable-{}.bin".format(index), 100, False)
            for index in range(256)
        ]
        self.model_builder.set_remote_files(remote_files)
        self.model_builder.set_local_files(local_files)

        recorder = self.model_builder._ModelBuilder__record_lifecycle_persist_breadcrumb
        with patch.object(
                self.model_builder,
                "_ModelBuilder__record_lifecycle_persist_breadcrumb",
                wraps=recorder,
        ) as record:
            model = self.model_builder.build_model()

        self.assertEqual(256, len(model.get_file_ids()))
        record.assert_not_called()
        self.assertEqual([], [
            entry for entry in self.__trace_entries(collector)
            if entry["message"] in {"persist_authority_before", "persist_authority_after"}
        ])

        subject_id = ModelFile.build_file_id("stable-0.bin", None)
        self.model_builder.set_downloaded_files({subject_id})
        recorder = self.model_builder._ModelBuilder__record_lifecycle_persist_breadcrumb
        with patch.object(
                self.model_builder,
                "_ModelBuilder__record_lifecycle_persist_breadcrumb",
                wraps=recorder,
        ) as record:
            self.model_builder.build_model()

        self.assertEqual(
            ["persist_authority_before", "persist_authority_after"],
            [call.args[0] for call in record.call_args_list],
        )
        entries = self.__trace_entries(collector)
        self.assertEqual(
            {"persist_authority_before", "persist_authority_after"},
            {
                entry["message"] for entry in entries
                if entry["message"] in {"persist_authority_before", "persist_authority_after"}
            },
        )

        final_move_subject_id = ModelFile.build_file_id("stable-1.bin", None)
        self.model_builder.set_downloaded_files(set())
        self.model_builder.set_final_move_succeeded_files({final_move_subject_id})
        recorder = self.model_builder._ModelBuilder__record_lifecycle_persist_breadcrumb
        with patch.object(
                self.model_builder,
                "_ModelBuilder__record_lifecycle_persist_breadcrumb",
                wraps=recorder,
        ) as record:
            self.model_builder.build_model()

        self.assertEqual(
            ["persist_authority_before", "persist_authority_after"],
            [call.args[0] for call in record.call_args_list],
        )
        before_details = record.call_args_list[0].args[2]
        self.assertFalse(before_details["downloaded_marker_present"])
        self.assertTrue(before_details["final_move_marker_present"])

    def test_lifecycle_recorders_do_not_enumerate_marker_sets_while_trace_disabled(self):
        class IterationSentinel:
            def __iter__(self):
                raise AssertionError("disabled lifecycle recorder enumerated markers")

        self.__enable_trace(False)
        self.model_builder._ModelBuilder__downloaded_files = IterationSentinel()
        self.model_builder._ModelBuilder__final_move_succeeded_files = IterationSentinel()

        self.assertEqual(set(), self.model_builder.record_lifecycle_candidate_publication(Model(), "full_build"))
        self.model_builder.record_lifecycle_live_publication(Model(), Model(), {"ignored"}, "full_build", "pending")

    def test_build_model_preserves_validation_status_across_rebuilds(self):
        self.model_builder.set_remote_files([SystemFile("a", 100, False)])
        self.model_builder.set_local_files([SystemFile("a", 100, False)])
        self.model_builder.set_validation_statuses([
            ValidateStatus(
                file_id="a",
                state=ModelFile.State.VALIDATED,
                progress=100,
                error=None,
                corrupt_chunks=None
            )
        ])

        first_model = self.model_builder.build_model()
        self.assertEqual(ModelFile.State.VALIDATED, first_model.get_file("a").state)

        updated_local = SystemFile("a", 100, False)
        self.model_builder.set_local_files([updated_local])
        rebuilt_model = self.model_builder.build_model()

        self.assertEqual(ModelFile.State.VALIDATED, rebuilt_model.get_file("a").state)
        self.assertEqual(100, rebuilt_model.get_file("a").validation_progress)

    def test_build_duplicate_root_names_by_path_pair(self):
        remote_movies = SystemFile("dup", 10, False)
        remote_movies.path_pair_id = "movies"
        remote_movies.path_pair_name = "Movies"
        remote_tv = SystemFile("dup", 20, False)
        remote_tv.path_pair_id = "tv"
        remote_tv.path_pair_name = "TV"

        self.model_builder.set_remote_files([remote_movies, remote_tv])

        model = self.model_builder.build_model()

        self.assertEqual({"dup"}, model.get_file_names())
        self.assertEqual(
            {
                ModelFile.build_file_id("dup", "movies"),
                ModelFile.build_file_id("dup", "tv"),
            },
            model.get_file_ids()
        )
        with self.assertRaises(ModelError):
            model.get_file("dup")
        self.assertEqual(
            "movies",
            model.get_file(ModelFile.build_file_id("dup", "movies")).path_pair_id
        )
        self.assertEqual(
            "tv",
            model.get_file(ModelFile.build_file_id("dup", "tv")).path_pair_id
        )

    def test_build_deduplicates_local_only_roots_in_shared_local_directory(self):
        local_movies = SystemFile("dup", 10, False)
        local_movies.path_pair_id = "movies"
        local_movies.path_pair_name = "Movies"
        local_tv = SystemFile("dup", 20, False)
        local_tv.path_pair_id = "tv"
        local_tv.path_pair_name = "TV"

        self.model_builder.set_local_root_paths(
            {
                "movies": r"C:\seedsync\downloads\shared",
                "tv": r"C:\seedsync\downloads\..\downloads\shared",
            }
        )
        self.model_builder.set_local_files([local_movies, local_tv])

        model = self.model_builder.build_model()

        self.assertEqual({"dup"}, model.get_file_names())
        self.assertEqual(1, len(model.get_file_ids()))
        self.assertIn(model.get_file("dup").path_pair_id, {"movies", "tv"})

    def test_build_deduplicates_local_only_downloaded_roots_in_shared_local_directory(self):
        local_movies = SystemFile("dup", 10, False)
        local_movies.path_pair_id = "movies"
        local_movies.path_pair_name = "Movies"
        local_tv = SystemFile("dup", 20, False)
        local_tv.path_pair_id = "tv"
        local_tv.path_pair_name = "TV"

        self.model_builder.set_local_root_paths(
            {
                "movies": r"C:\seedsync\downloads\shared",
                "tv": r"C:\seedsync\downloads\..\downloads\shared",
            }
        )
        self.model_builder.set_local_files([local_movies, local_tv])
        self.model_builder.set_downloaded_files({ModelFile.build_file_id("dup", "movies")})

        model = self.model_builder.build_model()

        self.assertEqual({"dup"}, model.get_file_names())
        self.assertEqual(1, len(model.get_file_ids()))
        self.assertEqual(ModelFile.State.DOWNLOADED, model.get_file("dup").state)
        self.assertEqual("movies", model.get_file("dup").path_pair_id)

    def test_build_deduplicates_local_only_extracted_roots_in_shared_local_directory(self):
        local_movies = SystemFile("dup", 10, False)
        local_movies.path_pair_id = "movies"
        local_movies.path_pair_name = "Movies"
        local_tv = SystemFile("dup", 20, False)
        local_tv.path_pair_id = "tv"
        local_tv.path_pair_name = "TV"

        self.model_builder.set_local_root_paths(
            {
                "movies": r"C:\seedsync\downloads\shared",
                "tv": r"C:\seedsync\downloads\..\downloads\shared",
            }
        )
        self.model_builder.set_local_files([local_movies, local_tv])
        self.model_builder.set_downloaded_files({ModelFile.build_file_id("dup", "movies")})
        self.model_builder.set_extracted_files({ModelFile.build_file_id("dup", "movies")})

        model = self.model_builder.build_model()

        self.assertEqual({"dup"}, model.get_file_names())
        self.assertEqual(1, len(model.get_file_ids()))
        self.assertEqual(ModelFile.State.EXTRACTED, model.get_file("dup").state)
        self.assertEqual("movies", model.get_file("dup").path_pair_id)

    def test_build_keeps_local_only_roots_from_distinct_local_directories(self):
        local_movies = SystemFile("dup", 10, False)
        local_movies.path_pair_id = "movies"
        local_movies.path_pair_name = "Movies"
        local_tv = SystemFile("dup", 20, False)
        local_tv.path_pair_id = "tv"
        local_tv.path_pair_name = "TV"

        self.model_builder.set_local_root_paths(
            {
                "movies": r"C:\seedsync\downloads\movies",
                "tv": r"C:\seedsync\downloads\tv",
            }
        )
        self.model_builder.set_local_files([local_movies, local_tv])

        model = self.model_builder.build_model()

        self.assertEqual({"dup"}, model.get_file_names())
        self.assertEqual(
            {
                ModelFile.build_file_id("dup", "movies"),
                ModelFile.build_file_id("dup", "tv"),
            },
            model.get_file_ids()
        )
        with self.assertRaises(ModelError):
            model.get_file("dup")

    def test_build_keeps_managed_entry_over_local_only_twin_in_shared_directory(self):
        remote_movies = SystemFile("dup", 10, False)
        remote_movies.path_pair_id = "movies"
        remote_movies.path_pair_name = "Movies"
        local_movies = SystemFile("dup", 10, False)
        local_movies.path_pair_id = "movies"
        local_movies.path_pair_name = "Movies"
        local_tv = SystemFile("dup", 20, False)
        local_tv.path_pair_id = "tv"
        local_tv.path_pair_name = "TV"

        self.model_builder.set_local_root_paths(
            {
                "movies": r"C:\seedsync\downloads\shared",
                "tv": r"C:\seedsync\downloads\..\downloads\shared",
            }
        )
        self.model_builder.set_remote_files([remote_movies])
        self.model_builder.set_local_files([local_movies, local_tv])

        model = self.model_builder.build_model()

        self.assertEqual({"dup"}, model.get_file_names())
        self.assertEqual({ModelFile.build_file_id("dup", "movies")}, model.get_file_ids())
        self.assertEqual("movies", model.get_file("dup").path_pair_id)

    def test_build_keeps_status_backed_entry_over_local_only_twin_in_shared_directory(self):
        remote_movies = SystemFile("dup", 10, False)
        remote_movies.path_pair_id = "movies"
        remote_movies.path_pair_name = "Movies"
        local_tv = SystemFile("dup", 20, False)
        local_tv.path_pair_id = "tv"
        local_tv.path_pair_name = "TV"

        self.model_builder.set_local_root_paths(
            {
                "movies": r"C:\seedsync\downloads\shared",
                "tv": r"C:\seedsync\downloads\..\downloads\shared",
            }
        )
        self.model_builder.set_remote_files([remote_movies])
        self.model_builder.set_local_files([local_tv])

        for status_state, expected_state in (
            (LftpJobStatus.State.QUEUED, ModelFile.State.QUEUED),
            (LftpJobStatus.State.RUNNING, ModelFile.State.DOWNLOADING),
        ):
            with self.subTest(status_state=status_state):
                self.model_builder.set_lftp_statuses([])
                status_movies = LftpJobStatus(0, LftpJobStatus.Type.PGET, status_state, "dup", "")
                status_movies.path_pair_id = "movies"
                status_movies.path_pair_name = "Movies"
                self.model_builder.set_lftp_statuses([status_movies])

                model = self.model_builder.build_model()

                self.assertEqual({"dup"}, model.get_file_names())
                self.assertEqual({ModelFile.build_file_id("dup", "movies")}, model.get_file_ids())
                self.assertEqual("movies", model.get_file("dup").path_pair_id)
                self.assertEqual(expected_state, model.get_file("dup").state)

    def test_build_children_inherit_path_pair_metadata(self):
        remote_root = SystemFile("dup", 10, True)
        remote_root.path_pair_id = "movies"
        remote_root.path_pair_name = "Movies"
        remote_child = SystemFile("child", 10, False)
        remote_root.add_child(remote_child)

        self.model_builder.set_remote_files([remote_root])

        model = self.model_builder.build_model()
        built_root = model.get_file(ModelFile.build_file_id("dup", "movies"))
        built_child = built_root.get_children()[0]

        self.assertEqual("movies", built_root.path_pair_id)
        self.assertEqual("Movies", built_root.path_pair_name)
        self.assertEqual("movies", built_child.path_pair_id)
        self.assertEqual("Movies", built_child.path_pair_name)
        self.assertEqual(
            ModelFile.build_file_id(os.path.join("dup", "child"), "movies"),
            built_child.file_id
        )
