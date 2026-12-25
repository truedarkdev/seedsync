# Copyright 2017, Inderpreet Singh, All rights reserved.

import unittest
import copy
from datetime import datetime
import pickle
import sys

from system import SystemFile


class TestSystemFile(unittest.TestCase):
    def test_default_instance_is_compacted(self):
        self.assertLessEqual(sys.getsizeof(SystemFile("test", 0, False)), 112)

    def test_leaf_children_storage_is_lazy_but_public_list_remains_mutable(self):
        leaf = SystemFile("leaf", 0, False)
        self.assertIsNone(leaf._SystemFile__children)
        self.assertFalse(leaf.has_children)
        self.assertEqual([], list(leaf.iter_children()))
        self.assertIsNone(leaf._SystemFile__children)

        leaf.children.append(SystemFile("compat", 0))
        self.assertTrue(leaf.has_children)
        self.assertEqual(["compat"], [child.name for child in leaf.children])

    def test_compact_flags_serialize_without_removed_slot_names(self):
        file = SystemFile("dir", 0, True, is_staging=True)
        data = file.to_dict()

        self.assertTrue(data["is_dir"])
        self.assertTrue(data["is_staging"])

    def test_name(self):
        sf = SystemFile("test", 0, False)
        self.assertEqual("test", sf.name)

    def test_size(self):
        sf = SystemFile("", 42, False)
        self.assertEqual(42, sf.size)
        with self.assertRaises(ValueError) as context:
            # noinspection PyUnusedLocal
            sf = SystemFile("", -42, False)
        self.assertTrue("File size must be zero or greater" in str(context.exception))

    def test_is_dir(self):
        sf = SystemFile("", 0, True)
        self.assertEqual(True, sf.is_dir)
        sf = SystemFile("", 0, False)
        self.assertEqual(False, sf.is_dir)

    def test_time_created(self):
        sf = SystemFile("", 0, True, time_created=datetime(2018, 11, 9, 21, 40, 18))
        self.assertEqual(datetime(2018, 11, 9, 21, 40, 18), sf.timestamp_created)
        sf = SystemFile("", 0, True)
        self.assertIsNone(sf.timestamp_created)

    def test_time_modified(self):
        sf = SystemFile("", 0, True, time_modified=datetime(2018, 11, 9, 21, 40, 18))
        self.assertEqual(datetime(2018, 11, 9, 21, 40, 18), sf.timestamp_modified)
        sf = SystemFile("", 0, True)
        self.assertIsNone(sf.timestamp_modified)

    def test_mtime_ns_round_trips_without_changing_display_timestamp(self):
        displayed_time = datetime(2018, 11, 9, 21, 40, 18)
        sf = SystemFile("", 0, True, time_modified=displayed_time, mtime_ns=1541796018123456789)

        restored = SystemFile.from_dict(sf.to_dict())

        self.assertEqual(displayed_time, restored.timestamp_modified)
        self.assertEqual(1541796018123456789, restored.mtime_ns)

    def test_add_child(self):
        sf = SystemFile("", 0, True)
        sf.add_child(SystemFile("child1", 42, True))
        sf.add_child(SystemFile("child2", 99, False))
        self.assertEqual(2, len(sf.children))
        self.assertEqual("child1", sf.children[0].name)
        self.assertEqual(True, sf.children[0].is_dir)
        self.assertEqual(42, sf.children[0].size)
        self.assertEqual("child2", sf.children[1].name)
        self.assertEqual(False, sf.children[1].is_dir)
        self.assertEqual(99, sf.children[1].size)

    def test_is_staging(self):
        sf = SystemFile("test", 0, False, is_staging=True)
        self.assertTrue(sf.is_staging)

        sf.is_staging = False
        self.assertFalse(sf.is_staging)

    def test_staging_collision_round_trips_without_changing_staging_role(self):
        sf = SystemFile("test", 0, False)
        sf.has_staging_collision = True

        restored = SystemFile.from_dict(sf.to_dict())

        self.assertTrue(restored.has_staging_collision)
        self.assertFalse(restored.is_staging)

    def test_staging_origin_is_tristate_and_round_trips(self):
        final_only = SystemFile("final", 0, True, has_staging_origin=False)
        merged_staging = SystemFile("merged", 0, True, has_staging_origin=True)

        restored_final = SystemFile.from_dict(final_only.to_dict())
        restored_merged = SystemFile.from_dict(merged_staging.to_dict())
        legacy = SystemFile.from_dict({"name": "legacy", "size": 0, "is_dir": True})

        self.assertIs(False, restored_final.has_staging_origin)
        self.assertIs(True, restored_merged.has_staging_origin)
        self.assertIsNone(legacy.has_staging_origin)
        self.assertEqual(final_only, restored_final)
        self.assertEqual(merged_staging, restored_merged)
        self.assertIsNone(SystemFile("unknown", 0).has_staging_origin)

    def test_fail_add_child_to_file(self):
        sf = SystemFile("", 0, False)
        with self.assertRaises(TypeError) as context:
            sf.add_child(SystemFile("", 0, False))
        self.assertTrue("Cannot add children to a file" in str(context.exception))

    def test_equality_operator(self):
        a1 = SystemFile("a", 50, is_dir=True,
                        time_created=datetime(2018, 11, 9, 21, 40, 18),
                        time_modified=datetime(2018, 11, 9, 21, 40, 18))
        a1.add_child(SystemFile("aa", 40, is_dir=False))
        a1.add_child(SystemFile("ab", 10, is_dir=False))

        a2 = SystemFile("a", 50, is_dir=True,
                        time_created=datetime(2018, 11, 9, 21, 40, 18),
                        time_modified=datetime(2018, 11, 9, 21, 40, 18))
        a2.add_child(SystemFile("aa", 40, is_dir=False))
        a2.add_child(SystemFile("ab", 10, is_dir=False))

        a3 = SystemFile("a", 50, is_dir=True,
                        time_created=datetime(2018, 11, 9, 21, 40, 18),
                        time_modified=datetime(2018, 11, 9, 21, 40, 18))
        a3.add_child(SystemFile("aa", 40, is_dir=False))
        a3.add_child(SystemFile("ab", 11, is_dir=False))  # different child size

        a4 = SystemFile("a", 50, is_dir=True,
                        time_created=datetime(2018, 11, 9, 21, 40, 19),  # different timestamp
                        time_modified=datetime(2018, 11, 9, 21, 40, 18))
        a4.add_child(SystemFile("aa", 40, is_dir=False))
        a4.add_child(SystemFile("ab", 10, is_dir=False))

        self.assertTrue(a1 == a2)
        self.assertFalse(a1 == a3)
        self.assertFalse(a1 == a4)

    def test_scan_comparison_distinguishes_all_flags_and_ignores_stat_witness(self):
        baseline = SystemFile("entry", 1)
        changed = baseline.copy()
        changed.active_stat_witness = (1, 2, 3, 4, "test")
        self.assertEqual(changed.children, [])
        self.assertEqual(changed, baseline)
        self.assertNotEqual(baseline, SystemFile("entry", 1, is_dir=True))
        for field in ("is_staging", "has_staging_collision", "status_sidecar_ready",
                      "name_lossy", "has_staging_origin"):
            with self.subTest(field=field):
                changed = baseline.copy()
                setattr(changed, field, True)
                self.assertNotEqual(changed, baseline)
                previous = changed.copy()
                self.assertEqual(previous, changed)
                setattr(changed, field, False)
                self.assertNotEqual(previous, changed)
                if field in ("name_lossy", "has_staging_origin"):
                    self.assertNotEqual(changed, baseline)
                    setattr(changed, field, None)
                self.assertEqual(changed, baseline)

    def test_scan_comparison_honors_specialized_entry_properties(self):
        class Directory(SystemFile):
            @property
            def is_dir(self):
                return True

        entry = Directory("entry", 1)
        self.assertNotEqual(entry, SystemFile("entry", 1))
        self.assertEqual(entry, SystemFile("entry", 1, is_dir=True))

    def test_compact_storage_preserves_recursive_copy_pickle_and_diagnostics(self):
        root = SystemFile("root", 10, is_dir=True)
        root.has_staging_origin = False
        root.path_pair_id = "pair"
        root.path_pair_name = "Pair"
        root.status_sidecar_ready = True
        root.add_child(SystemFile("child", 10))

        copied = copy.deepcopy(root)
        restored = pickle.loads(pickle.dumps(root))

        self.assertEqual(root, copied)
        self.assertEqual(root, restored)
        self.assertEqual("child", restored.children[0].name)
        self.assertIn("_SystemFile__status_sidecar_ready", repr(root))
        self.assertIn("_SystemFile__has_staging_origin", repr(root))
        self.assertFalse(hasattr(root, "__dict__"))
