# Copyright 2017, Inderpreet Singh, All rights reserved.

import unittest
import copy
from datetime import datetime, timedelta, tzinfo
import multiprocessing
import pickle
import sys

from model import ModelFile


def _send_model_file(connection, file: ModelFile) -> None:
    try:
        connection.send(file)
    finally:
        connection.close()


class TestModelFile(unittest.TestCase):
    def test_comparison_ignores_only_bookkeeping_across_packed_and_sparse_fields(self):
        left, right = ModelFile("name", False), ModelFile("name", False)
        left.local_size = right.local_size = 0
        right.local_present = True
        right.resume_checkpoint_present = True
        self.assertEqual(left, right)
        right.download_progress = 0
        self.assertNotEqual(left, right)
        left.download_progress = 0
        self.assertEqual(left, right)
        right.local_present = False
        self.assertNotEqual(left, right)
        right.local_present = True
        right.final_move_pending = True
        self.assertNotEqual(left, right)

    def test_detached_snapshot_preserves_tree_links_and_runtime_in_isolation(self):
        root = ModelFile("folder", True)
        root.download_progress = 60
        root.path_pair_id = "pair-a"
        root.path_pair_name = "Pair A"
        root.remote_present = True
        root.remote_has_transferable_content = False
        root.update_timestamp = datetime(2026, 1, 1, 10, 30, fold=1)
        nested = ModelFile("nested", True)
        leaf = ModelFile("leaf", False)
        leaf.corrupt_chunks = [2, 4]
        root.add_child(nested)
        nested.add_child(leaf)

        snapshot = leaf.detached_snapshot()

        self.assertEqual(copy.deepcopy(leaf), snapshot)
        self.assertIsNot(leaf, snapshot)
        self.assertIs(snapshot, snapshot.parent.get_children()[0])
        self.assertIs(snapshot.parent, snapshot.parent.parent.get_children()[0])
        self.assertIsNot(root, snapshot.parent.parent)
        self.assertEqual(copy.deepcopy(root).__getstate__(), snapshot.parent.parent.__getstate__())
        self.assertEqual(1, snapshot.parent.parent.update_timestamp.fold)
        snapshot.corrupt_chunks = [8]
        snapshot.parent.parent.download_progress = 80
        self.assertEqual([2, 4], leaf.corrupt_chunks)
        self.assertEqual(60, root.download_progress)

    def test_detached_snapshot_preserves_timestamp_aliases_and_mutable_subclasses(self):
        class FileName(str):
            pass

        class FileWithMetadata(ModelFile):
            pass

        class MutableZone(tzinfo):
            def utcoffset(self, dt):
                return timedelta(0)

        name = FileName("folder")
        name.labels = ["original"]
        zone = MutableZone()
        zone.labels = ["original"]
        stamp = datetime(2026, 1, 1, fold=1)
        aware = stamp.replace(tzinfo=zone)
        root = ModelFile(name, True)
        root.local_modified_timestamp = stamp
        root.remote_modified_timestamp = aware
        child = FileWithMetadata("leaf", False)
        child.local_modified_timestamp = stamp
        child.remote_modified_timestamp = aware
        child.metadata = {"stamp": stamp, "names": [name]}
        root.add_child(child)

        snapshot = root.detached_snapshot()
        copied_child = snapshot.get_children()[0]

        self.assertIsInstance(copied_child, FileWithMetadata)
        self.assertIs(snapshot, copied_child.parent)
        self.assertIsNot(stamp, snapshot.local_modified_timestamp)
        self.assertEqual(1, snapshot.local_modified_timestamp.fold)
        self.assertIs(snapshot.local_modified_timestamp, copied_child.local_modified_timestamp)
        self.assertIs(snapshot.local_modified_timestamp, copied_child.metadata["stamp"])
        self.assertIs(snapshot.remote_modified_timestamp, copied_child.remote_modified_timestamp)
        self.assertIsNot(zone, snapshot.remote_modified_timestamp.tzinfo)
        self.assertIs(snapshot.name, copied_child.metadata["names"][0])
        snapshot.name.labels.append("snapshot")
        snapshot.remote_modified_timestamp.tzinfo.labels.append("snapshot")
        self.assertEqual(["original"], name.labels)
        self.assertEqual(["original"], zone.labels)

    def test_default_instance_is_compacted_and_runtime_sidecar_is_lazy(self):
        file = ModelFile("test", False)
        self.assertLessEqual(sys.getsizeof(file), 176)
        self.assertIsNone(file._ModelFile__runtime)
        self.assertIsNone(file._ModelFile__children)
        self.assertEqual([], file.get_children())
        self.assertIsNone(file._ModelFile__children)
        file.transferred_size = 1
        self.assertIsNotNone(file._ModelFile__runtime)
        file.transferred_size = None
        self.assertIsNone(file._ModelFile__runtime)

    def test_final_move_pending_is_a_transient_boolean(self):
        file = ModelFile("test", False)
        self.assertFalse(file.final_move_pending)
        self.assertIsNone(file._ModelFile__runtime)

        file.final_move_pending = True
        self.assertTrue(file.final_move_pending)
        copied = copy.deepcopy(file)
        self.assertTrue(copied.final_move_pending)
        self.assertEqual(file, copied)

        copied.final_move_pending = False
        self.assertFalse(copied.final_move_pending)
        with self.assertRaises(TypeError):
            file.final_move_pending = 1

    def test_sparse_runtime_preserves_legacy_unchecked_extractable_values(self):
        file = ModelFile("test", False)
        file.is_extractable = 0
        file.is_stoppable = []

        self.assertIs(type(file.is_extractable), int)
        self.assertEqual(0, file.is_extractable)
        self.assertEqual([], file.is_stoppable)
        self.assertIsNotNone(file._ModelFile__runtime)

    def test_name(self):
        file = ModelFile("test", False)
        self.assertEqual("test", file.name)

    def test_is_dir(self):
        file = ModelFile("test", False)
        self.assertEqual(False, file.is_dir)
        file = ModelFile("test", True)
        self.assertEqual(True, file.is_dir)

    def test_state(self):
        file = ModelFile("test", False)

        file.state = ModelFile.State.DOWNLOADING
        self.assertEqual(ModelFile.State.DOWNLOADING, file.state)

        with self.assertRaises(TypeError):
            file.state = "BadState"

    def test_local_size(self):
        file = ModelFile("test", False)

        file.local_size = 100
        self.assertEqual(100, file.local_size)
        file.local_size = None
        self.assertEqual(None, file.local_size)

        with self.assertRaises(TypeError):
            file.local_size = "BadValue"
        with self.assertRaises(ValueError):
            file.local_size = -100

    def test_remote_size(self):
        file = ModelFile("test", False)

        file.remote_size = 100
        self.assertEqual(100, file.remote_size)
        file.remote_size = None
        self.assertEqual(None, file.remote_size)

        with self.assertRaises(TypeError):
            file.remote_size = "BadValue"
        with self.assertRaises(ValueError):
            file.remote_size = -100

    def test_transferred_size(self):
        file = ModelFile("test", False)

        file.transferred_size = 100
        self.assertEqual(100, file.transferred_size)
        file.transferred_size = None
        self.assertEqual(None, file.transferred_size)

        with self.assertRaises(TypeError):
            file.transferred_size = "BadValue"
        with self.assertRaises(ValueError):
            file.transferred_size = -100

    def test_download_progress(self):
        file = ModelFile("test", False)

        file.download_progress = 100
        self.assertEqual(100, file.download_progress)
        file.download_progress = 0
        self.assertEqual(0, file.download_progress)
        file.download_progress = None
        self.assertEqual(None, file.download_progress)

        with self.assertRaises(TypeError):
            file.download_progress = "BadValue"
        with self.assertRaises(ValueError):
            file.download_progress = -100
        with self.assertRaises(ValueError):
            file.download_progress = 101

    def test_downloading_speed(self):
        file = ModelFile("test", False)

        file.downloading_speed = 100
        self.assertEqual(100, file.downloading_speed)
        file.downloading_speed = None
        self.assertEqual(None, file.downloading_speed)

        with self.assertRaises(TypeError):
            file.downloading_speed = "BadValue"
        with self.assertRaises(ValueError):
            file.downloading_speed = -100

    def test_update_timestamp(self):
        file = ModelFile("test", False)

        now = datetime.now()
        file.update_timestamp = now
        self.assertEqual(now, file.update_timestamp)

        with self.assertRaises(TypeError):
            file.update_timestamp = 100

    def test_eta(self):
        file = ModelFile("test", False)

        file.eta = 100
        self.assertEqual(100, file.eta)
        file.eta = None
        self.assertEqual(None, file.eta)

        with self.assertRaises(TypeError):
            file.eta = "BadValue"
        with self.assertRaises(ValueError):
            file.eta = -100

    def test_is_extractable(self):
        file = ModelFile("test", True)
        file.is_extractable = True
        self.assertTrue(file.is_extractable)
        file.is_extractable = False
        self.assertFalse(file.is_extractable)

    def test_local_created_timestamp(self):
        file = ModelFile("test", False)
        self.assertIsNone(file.local_created_timestamp)

        now = datetime.now()
        file.local_created_timestamp = now
        self.assertEqual(now, file.local_created_timestamp)

        with self.assertRaises(TypeError):
            file.local_created_timestamp = 100

    def test_local_modified_timestamp(self):
        file = ModelFile("test", False)
        self.assertIsNone(file.local_modified_timestamp)

        now = datetime.now()
        file.local_modified_timestamp = now
        self.assertEqual(now, file.local_modified_timestamp)

        with self.assertRaises(TypeError):
            file.local_modified_timestamp = 100

    def test_remote_created_timestamp(self):
        file = ModelFile("test", False)
        self.assertIsNone(file.remote_created_timestamp)

        now = datetime.now()
        file.remote_created_timestamp = now
        self.assertEqual(now, file.remote_created_timestamp)

        with self.assertRaises(TypeError):
            file.remote_created_timestamp = 100

    def test_remote_modified_timestamp(self):
        file = ModelFile("test", False)
        self.assertIsNone(file.remote_modified_timestamp)

        now = datetime.now()
        file.remote_modified_timestamp = now
        self.assertEqual(now, file.remote_modified_timestamp)

        with self.assertRaises(TypeError):
            file.remote_modified_timestamp = 100

    def test_downloaded_timestamp_accepts_datetime_and_null(self):
        file = ModelFile("test", False)
        self.assertIsNone(file.downloaded_timestamp)
        now = datetime.now()
        file.downloaded_timestamp = now
        self.assertEqual(now, file.downloaded_timestamp)
        file.downloaded_timestamp = None
        self.assertIsNone(file.downloaded_timestamp)
        with self.assertRaises(TypeError):
            file.downloaded_timestamp = 100

    def test_equality_operator(self):
        # check that timestamp does not affect equality
        now = datetime.now()
        file1 = ModelFile("test", False)
        file1.local_size = 100
        file1.update_timestamp = now
        file2 = ModelFile("test", False)
        file2.local_size = 200
        file2.update_timestamp = now
        self.assertFalse(file1 == file2)

        file2.local_size = 100
        file2.update_timestamp = datetime.now()
        self.assertTrue(file1 == file2)

    def test_child(self):
        file_parent = ModelFile("parent", True)
        file_child1 = ModelFile("child1", True)
        file_child2 = ModelFile("child2", False)
        self.assertEqual(0, len(file_parent.get_children()))
        file_parent.add_child(file_child1)
        self.assertEqual([file_child1], file_parent.get_children())
        file_parent.add_child(file_child2)
        self.assertEqual([file_child1, file_child2], file_parent.get_children())

    def test_iter_children(self):
        file_parent = ModelFile("parent", True)
        file_child1 = ModelFile("child1", True)
        file_child2 = ModelFile("child2", False)

        children_snapshot = file_parent.get_children()
        self.assertEqual([], list(file_parent.iter_children()))

        file_parent.add_child(file_child1)
        self.assertEqual([], children_snapshot)
        self.assertEqual([file_child1], list(file_parent.iter_children()))

        file_parent.add_child(file_child2)
        self.assertEqual([], children_snapshot)
        self.assertEqual([file_child1, file_child2], file_parent.get_children())
        self.assertEqual([file_child1, file_child2], list(file_parent.iter_children()))

    def test_child_equality(self):
        l_a = ModelFile("a", True)
        l_a.remote_size = 3+1+2
        l_aa = ModelFile("aa", True)
        l_aa.remote_size = 3+1
        l_a.add_child(l_aa)
        l_aaa = ModelFile("aaa", False)
        l_aaa.remote_size = 1
        l_aa.add_child(l_aaa)
        l_aab = ModelFile("aab", False)
        l_aab.remote_size = 3
        l_aa.add_child(l_aab)
        l_ab = ModelFile("ab", False)
        l_ab.remote_size = 2
        l_a.add_child(l_ab)

        r_a = ModelFile("a", True)
        r_a.remote_size = 3+1+2
        r_aa = ModelFile("aa", True)
        r_aa.remote_size = 3+1
        r_a.add_child(r_aa)
        r_aaa = ModelFile("aaa", False)
        r_aaa.remote_size = 1
        r_aa.add_child(r_aaa)
        r_aab = ModelFile("aab", False)
        r_aab.remote_size = 3
        r_aa.add_child(r_aab)
        r_ab = ModelFile("ab", False)
        r_ab.remote_size = 2
        r_a.add_child(r_ab)

        self.assertEqual(l_a, r_a)

        r_aaa.remote_size = 2
        self.assertNotEqual(l_a, r_a)

    def test_fail_add_child_to_nondir(self):
        file_parent = ModelFile("parent", False)
        file_child1 = ModelFile("child1", True)
        with self.assertRaises(TypeError) as context:
            file_parent.add_child(file_child1)
        self.assertTrue(str(context.exception).startswith("Cannot add child to a non-directory"))

    def test_fail_add_child_twice(self):
        file_parent = ModelFile("parent", True)
        file_parent.add_child(ModelFile("child1", True))
        file_parent.add_child(ModelFile("child2", True))
        with self.assertRaises(ValueError) as context:
            file_parent.add_child(ModelFile("child1", True))
        self.assertTrue(str(context.exception).startswith("Cannot add child more than once"))
        with self.assertRaises(ValueError) as context:
            file_parent.add_child(ModelFile("child2", True))
        self.assertTrue(str(context.exception).startswith("Cannot add child more than once"))

    def test_full_path(self):
        file_a = ModelFile("a", True)
        file_aa = ModelFile("aa", True)
        file_a.add_child(file_aa)
        file_aaa = ModelFile("aaa", True)
        file_aa.add_child(file_aaa)
        file_ab = ModelFile("ab", True)
        file_a.add_child(file_ab)
        self.assertEqual("a", file_a.full_path)
        self.assertEqual("a/aa", file_aa.full_path)
        self.assertEqual("a/aa/aaa", file_aaa.full_path)
        self.assertEqual("a/ab", file_ab.full_path)

    def test_parent(self):
        a = ModelFile("a", True)
        aa = ModelFile("aa", True)
        a.add_child(aa)
        aaa = ModelFile("aaa", False)
        aa.add_child(aaa)
        self.assertIsNone(a.parent)
        self.assertEqual(a, aa.parent)
        self.assertEqual(aa, aaa.parent)

    def test_compact_storage_preserves_compatibility_equality_and_recursive_copy_pickle(self):
        root = ModelFile("root", True)
        child = ModelFile("child", False)
        root.add_child(child)
        root.remote_size = 10
        root.local_size = 10

        equivalent = ModelFile("root", True)
        equivalent_child = ModelFile("child", False)
        equivalent.add_child(equivalent_child)
        equivalent.remote_size = 10
        equivalent.local_size = 10
        equivalent.remote_present = True
        equivalent.local_present = True
        equivalent.remote_has_transferable_content = True
        equivalent.update_timestamp = datetime(2000, 1, 1)

        copied = copy.deepcopy(root)
        restored = pickle.loads(pickle.dumps(root))

        self.assertEqual(root, equivalent)
        self.assertEqual(root, copied)
        self.assertEqual(root, restored)
        self.assertIs(restored.get_children()[0].parent, restored)
        self.assertIn("_ModelFile__update_timestamp", repr(root))
        self.assertFalse(hasattr(root, "__dict__"))

    def test_compact_storage_preserves_parent_child_graph_across_process_boundary(self):
        root = ModelFile("root", True)
        root.add_child(ModelFile("child", False))
        receive_connection, send_connection = multiprocessing.Pipe(duplex=False)
        process = multiprocessing.get_context("spawn").Process(
            target=_send_model_file,
            args=(send_connection, root),
        )
        process.start()
        send_connection.close()
        try:
            received = receive_connection.recv()
        finally:
            receive_connection.close()
            process.join(timeout=5)
            if process.is_alive():
                process.terminate()
                process.join()

        self.assertEqual(0, process.exitcode)
        self.assertEqual(root, received)
        self.assertIs(received, received.get_children()[0].parent)
