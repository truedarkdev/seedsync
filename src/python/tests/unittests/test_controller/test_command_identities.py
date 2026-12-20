import json
import os
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from controller import Controller
from model import Model, ModelFile


class TestControllerCommandIdentities(unittest.TestCase):
    @staticmethod
    def _controller_for_model(model: Model) -> Controller:
        controller = Controller.__new__(Controller)
        Controller._Controller__bind_model_reads(controller)
        controller._Controller__model = model
        controller._Controller__model_lock = threading.RLock()
        controller._Controller__context = SimpleNamespace()
        return controller

    def test_legacy_file_snapshot_keeps_committed_progress_and_owns_children(self):
        root = ModelFile("folder", True)
        root.download_progress = 40
        root.transferred_size = 400
        child = ModelFile("file.bin", False)
        child.local_size = 400
        root.add_child(child)
        model = Model()
        model.add_file(root)
        controller = self._controller_for_model(model)

        root.download_progress = 60
        root.transferred_size = 600
        snapshot, = controller.get_model_files()
        self.assertEqual(40, snapshot.download_progress)
        self.assertEqual(400, snapshot.transferred_size)
        child.local_size = 600
        copied_child, = snapshot.get_children()
        self.assertIs(copied_child.parent, snapshot)
        self.assertEqual(400, copied_child.local_size)

    def test_returns_immutable_rendered_metadata_without_copying_children(self):
        root = ModelFile("release", True)
        root.path_pair_id = "movies"
        for index in range(2000):
            child = ModelFile("episode-{}.mkv".format(index), False)
            child.path_pair_id = "movies"
            root.add_child(child)

        model = Model()
        model.add_file(root)
        controller = self._controller_for_model(model)

        with patch("copy.deepcopy", side_effect=AssertionError), \
                patch.object(ModelFile, "detached_snapshot", side_effect=AssertionError):
            controller.command_targets.refresh()
            identities = controller.command_targets.identities()

        self.assertEqual(2001, len(identities))
        self.assertIn((root.file_id, root.name, root.path_pair_id), identities)
        self.assertIn((
            ModelFile.build_file_id("release/episode-0.mkv", "movies"),
            "episode-0.mkv", "movies",
        ), identities)
        self.assertIsInstance(identities, tuple)
        self.assertIsInstance(identities[0], tuple)

    def test_accessor_returns_published_snapshot_without_acquiring_model_lock(self):
        root = ModelFile("release", True)
        model = Model()
        model.add_file(root)
        controller = self._controller_for_model(model)
        controller.command_targets.refresh()

        class FailingLock:
            def __enter__(self):
                raise AssertionError("published identity reads must not acquire model lock")

            def __exit__(self, exc_type, exc_value, traceback):
                return False

        controller._Controller__model_lock = FailingLock()

        self.assertEqual(
            ((root.file_id, root.name, root.path_pair_id),),
            controller.command_targets.identities(),
        )

    def test_exact_lookup_uses_the_published_index_without_iterating_any_rows(self):
        class Rows(tuple):
            published = False

            def __iter__(self):
                if self.published:
                    raise AssertionError("searched all published identities")
                return super().__iter__()

        model = Model()
        root, selected = ModelFile("folder", True), ModelFile("child", False)
        root.path_pair_id = selected.path_pair_id = "pair"
        root.add_child(selected)
        model.add_file(root)
        controller = self._controller_for_model(model)
        records = Rows(model.rendered_command_identities())
        controller.command_targets.install(records)
        records.published = True
        self.assertEqual(((selected.file_id, "child", "pair"),),
                         controller.command_targets.identities(selected.file_id))
        self.assertEqual((), controller.command_targets.identities("missing"))
        self.assertIs(selected, controller.command_targets.resolve(selected.file_id))

    def test_owner_additions_splice_exact_command_order_with_large_unrelated_model(self):
        def make_root(name, pair):
            root = ModelFile(name, True)
            root.path_pair_id = pair
            root.local_present = True
            child = ModelFile("payload.bin", False)
            child.path_pair_id = pair
            child.local_present = True
            root.add_child(child)
            return root

        model = Model()
        for name in (f"entry-{index:03d}" for index in range(300)):
            model.add_file(make_root(name, "source"))
        model.set_tree_file_count(600)
        standing = model.get_file(ModelFile.build_file_id("entry-100", "source"))
        standing_publication = model.published_file(standing.file_id)
        controller = self._controller_for_model(model)
        controller.command_targets.refresh()
        scoped_render = Model()
        for name in ("entry-050-a", "entry-050-b", "entry-150-a"):
            scoped_render.add_file(make_root(name, "source"))
        scoped_render.set_tree_file_count(6)
        plan = model.prepare_owner_additions(scoped_render, frozenset(scoped_render.get_file_ids()), 0)
        self.assertIsNotNone(plan)
        expected = plan.shape.rendered_command_identities()
        identities = controller.command_targets.additions(scoped_render, model)
        self.assertEqual(identities, expected)
        self.assertEqual(len(identities), 606)
        self.assertTrue(model.owner_additions_current(plan))

        model.install_prevalidated_owner_additions(plan)
        controller.command_targets.install(identities)
        self.assertEqual(model.tree_file_count, 606)
        self.assertEqual(controller.command_targets.identities(), expected)
        self.assertIs(model.get_file(standing.file_id), standing)
        self.assertIs(model.published_file(standing.file_id), standing_publication)
        model.add_file(make_root("later", "source"))
        self.assertIsNone(controller.command_targets.additions(scoped_render, model))

    def test_progress_refresh_keeps_the_exact_index_without_walking_another_root(self):
        def folder(names, percent=0):
            root = ModelFile("running", True)
            root.path_pair_id = "one"
            root.download_progress = percent
            for name in names:
                child = ModelFile(name, False)
                child.path_pair_id = "one"
                root.add_child(child)
            return root

        model = Model()
        original = folder(["left", "right"])
        model.add_file(original)
        model.add_file(ModelFile("peer", True))
        targets = self._controller_for_model(model).command_targets
        targets.refresh()
        before = targets.identities()
        with patch.object(model, "rendered_command_identities", side_effect=AssertionError("global walk")):
            model.update_file(folder(["left", "right"], 50))
            targets.refresh()
            self.assertIs(before, targets.identities())
            self.assertEqual(model.structure_generation, targets._snapshot.generation)
        for names in (["right", "left"], ["right", "other"], ["right"]):
            model.update_file(folder(names))
            targets.refresh()
            self.assertEqual(model.rendered_command_identities(), targets.identities())
        model.remove_file("peer")
        targets.refresh()
        self.assertEqual(model.rendered_command_identities(), targets.identities())

    def test_structural_refresh_does_not_visit_unchanged_folder_children(self):
        def folder(pair, leaf):
            root, child = ModelFile("folder", True), ModelFile(leaf, False)
            root.path_pair_id = child.path_pair_id = pair
            root.add_child(child)
            return root

        model = Model()
        left = folder("a", "old")
        peer = folder("b", "keep")
        model.add_file(left)
        model.add_file(peer)
        targets = self._controller_for_model(model).command_targets
        targets.refresh()
        old_id = next(left.iter_children()).file_id
        stable_id = next(peer.iter_children()).file_id
        changed = folder("a", "new")
        new_id = next(changed.iter_children()).file_id
        children = ModelFile.iter_children

        def scoped(root):
            if root is peer:
                raise AssertionError("unrelated folder traversed")
            return children(root)

        with patch.object(ModelFile, "iter_children", scoped):
            model.update_file(changed)
            targets.refresh()
            self.assertEqual((), targets.identities(old_id))
            self.assertEqual(((new_id, "new", "a"),), targets.identities(new_id))
            self.assertEqual(((stable_id, "keep", "b"),), targets.identities(stable_id))
            model.remove_file(changed.file_id)
            model.add_file(folder("a", "again"))
            targets.refresh()
            self.assertEqual((), targets.identities(new_id))
        self.assertIsNone(model.rendered_command_identities(limit=3))
        self.assertEqual(targets.identities(), model.rendered_command_identities(limit=4))

    def test_batch_and_in_place_replacements_invalidate_each_affected_branch(self):
        model = Model()
        roots = [ModelFile(name, True) for name in ("left", "right")]
        for root in roots:
            root.add_child(ModelFile("original", False))
            model.add_file(root)
        targets = self._controller_for_model(model).command_targets
        targets.refresh()
        for root in roots:
            root.add_child(ModelFile("added", False))
            model.update_file(root)
        expected = model.rendered_command_identities()
        self.assertEqual(6, len(expected))
        targets.refresh()
        self.assertEqual(expected, targets.identities())

    def test_refresh_replaces_snapshot_after_model_publication(self):
        first = ModelFile("first", False)
        model = Model()
        model.add_file(first)
        controller = self._controller_for_model(model)
        controller.command_targets.refresh()

        second = ModelFile("second", False)
        model.add_file(second)
        controller.command_targets.refresh()

        self.assertCountEqual(
            tuple((file.file_id, file.name, file.path_pair_id) for file in model.iter_files_by_id()),
            controller.command_targets.identities(),
        )

    def test_exact_named_descendant_uses_current_root_without_scanning_other_trees(self):
        model = Model()
        selected = None
        for pair in ("pair-a", "pair-b"):
            root = ModelFile("same-name", True)
            root.path_pair_id = pair
            child = ModelFile("selected.bin", False)
            child.path_pair_id = pair
            root.add_child(child)
            model.add_file(root)
            selected = child
        controller = self._controller_for_model(model)
        controller.command_targets.refresh()
        target = selected.file_id
        with patch.object(model, "iter_files_by_id", side_effect=AssertionError("unrelated trees were scanned")):
            self.assertIs(selected, controller.command_targets.resolve(target))

        model.remove_file(selected.parent.file_id)
        self.assertIsNone(controller.command_targets.resolve(target))

    def test_duplicate_rendered_identity_uses_established_lookup_order(self):
        model = Model()
        root = ModelFile("release", True)
        nested = ModelFile("season", True)
        leaf = ModelFile("same.bin", False)
        alias = ModelFile(os.path.join("season", "same.bin"), False)
        for file in (root, nested, leaf, alias):
            file.path_pair_id = "pair-a"
        nested.add_child(leaf)
        root.add_child(nested)
        root.add_child(alias)
        model.add_file(root)
        controller = self._controller_for_model(model)
        controller.command_targets.refresh()
        self.assertEqual(leaf.file_id, alias.file_id)
        self.assertEqual((), controller.command_targets.identities(leaf.file_id))
        self.assertIs(alias, controller.command_targets.resolve(leaf.file_id))

    def test_named_file_identity_keeps_the_exact_json_encoding(self):
        for path, pair in (("film/日本語😀.mkv", "Ä"), ('folder/"quote".bin', 'one\\two'), ("\n\t", "")):
            self.assertEqual(json.dumps([pair, path], separators=(",", ":")), ModelFile.build_file_id(path, pair))
