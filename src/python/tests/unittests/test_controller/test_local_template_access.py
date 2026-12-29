"""Local-only candidate comparison must not hand private children to callers."""

from concurrent.futures import ThreadPoolExecutor
from copy import copy, deepcopy
import pickle
from threading import Barrier, Event
from unittest.mock import patch

import pytest

from common.breadcrumb_trace import BreadcrumbTraceCollector
from controller import ModelBuilder
from model import ModelDiffUtil, ModelFile
from system import SystemFile


def _folder():
    root = SystemFile("library", 9, True)
    root.path_pair_id = "one"
    disk = SystemFile("disk", 9, True)
    disk.add_child(SystemFile("leaf.zip", 9))
    root.add_child(disk)
    return root


def _read(row):
    disk, = row.get_children()
    leaf, = disk.iter_children()
    assert leaf.parent is disk and disk.parent is row
    return leaf


def _build():
    builder = ModelBuilder(publish_rendered_roots=False)
    builder.set_local_files([_folder()])
    key = ModelFile.build_file_id("library", "one")
    return builder, key, builder.build_model()


def test_candidate_diff_avoids_cloning_children_until_access():
    builder, key, baseline = _build()
    builder.request_rebuild()
    copy_node = ModelFile._ModelFile__copy_render_node
    calls = []

    def observe(row, *args, **kwargs):
        calls.append(row.name)
        return copy_node(row, *args, **kwargs)

    with patch.object(ModelFile, "_ModelFile__copy_render_node", observe):
        candidate = builder.build_model()
        assert ModelDiffUtil.diff_models(baseline, candidate) == []
        current = candidate.get_file(key)
        assert current.child_count == 1
        assert "leaf.zip" not in calls
        leaf = _read(current)
        assert _read(current) is leaf and calls.count("leaf.zip") == 1
    leaf.local_size = 44
    assert _read(baseline.get_file(key)).local_size == 9
    builder.request_rebuild()
    next_model = builder.build_model()
    assert len(ModelDiffUtil.diff_models(candidate, next_model)) == 1
    assert _read(next_model.get_file(key)).local_size == 9


@pytest.mark.parametrize("clone", [
    deepcopy, lambda row: pickle.loads(pickle.dumps(row)),
    ModelFile.detached_snapshot, ModelFile.copy_render_tree,
])
def test_candidate_copy_has_independent_parents_and_children(clone):
    builder, key, _ = _build()
    builder.request_rebuild()
    current = builder.build_model().get_file(key)
    duplicate = clone(current)
    assert duplicate == current and duplicate is not current
    _read(duplicate).local_size = 33
    assert _read(current).local_size == 9 and duplicate != current


def test_addition_and_shallow_copy_keep_existing_semantics():
    builder, key, baseline = _build()
    builder.request_rebuild()
    current = builder.build_model().get_file(key)
    with pytest.raises(ValueError):
        current.add_child(ModelFile("disk", True))
    current.add_child(ModelFile("second", False))
    assert current.child_count == 2 and baseline.get_file(key).child_count == 1
    builder.request_rebuild()
    next_row = builder.build_model().get_file(key)
    assert next_row.child_count == 1
    assert next(copy(next_row).iter_children()) is next(next_row.iter_children())


def test_readers_see_one_graph_after_the_cache_is_invalidated():
    builder, key, baseline = _build()
    builder.request_rebuild()
    current = builder.build_model().get_file(key)
    builder.clear()
    ready = Barrier(4)

    def visit(_):
        ready.wait(timeout=5)
        return _read(current)

    with ThreadPoolExecutor(max_workers=4) as readers:
        leaves = list(readers.map(visit, range(4)))
    assert all(leaf is leaves[0] for leaf in leaves)
    assert leaves[0] is not _read(baseline.get_file(key))


@pytest.mark.parametrize("mode", ["disabled", "enabled", "failed"])
def test_bounded_observation_keeps_candidate_isolated_and_preserves_receipt(mode):
    builder, key, original = _build()
    collector = BreadcrumbTraceCollector(
        lambda: mode != "disabled", max_entries=32, policy={"default": "off", "rules": {"model.presentation": "info"}},
    )
    emitter = collector.create_emitter()
    builder.set_stop_resume_trace_breadcrumb(emitter)
    calls = []
    copy_node = ModelFile._ModelFile__copy_render_node

    def observe(row, *args, **kwargs):
        calls.append(row.name)
        return copy_node(row, *args, **kwargs)

    try:
        builder.request_rebuild()
        with patch.object(ModelFile, "_ModelFile__copy_render_node", observe), \
                patch.object(emitter, "record", wraps=emitter.record) as record:
            if mode == "failed":
                record.side_effect = RuntimeError("observation unavailable")
            model = builder.build_model()
            assert record.called is (mode != "disabled")
            assert not ModelDiffUtil.diff_models(original, model)
            assert "leaf.zip" not in calls
        # In-memory mode drains pending emitter records when queried.
        entries = collector.snapshot()["entries"]
        assert collector.wait_for_ingress(2)
        receipts = [row["details"] for row in entries
                    if row["message"] == "model_presentation_anomaly"]
        if mode == "enabled":
            receipt, = receipts
            assert receipt["derived_visible_state"] == "local_only"
            assert receipt["child_counts"]["local_only_presentation"] == 1
        else:
            assert not receipts
        current = model.get_file(key)
        assert _read(current).local_size == 9
    finally:
        collector.close(timeout=2)


def test_first_access_to_one_folder_does_not_block_another():
    builder, key, _ = _build()
    builder.request_rebuild()
    held = builder.build_model().get_file(key)
    builder.request_rebuild()
    peer = builder.build_model().get_file(key)
    started, release = Event(), Event()
    copy_node = ModelFile._ModelFile__copy_render_node

    def observe(row, *args, **kwargs):
        if row.name == "leaf.zip" and not started.is_set():
            started.set()
            assert release.wait(5)
        return copy_node(row, *args, **kwargs)

    with patch.object(ModelFile, "_ModelFile__copy_render_node", observe), ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(_read, held)
        try:
            assert started.wait(2)
            second = pool.submit(_read, peer).result(timeout=2)
            assert not first.done()
            second.local_size = 27
        finally:
            release.set()
        assert first.result(timeout=2).local_size == 9


def test_custom_child_comparison_cannot_capture_private_rows():
    class Visitor(ModelFile):
        def __eq__(self, other):
            self.seen = other
            return super().__eq__(other)

    visitor = ModelFile("library", True)
    volume = ModelFile("disk", True)
    leaf = Visitor("leaf.zip", False)
    volume.add_child(leaf)
    visitor.add_child(volume)
    assert visitor._capture_local_template() is None
    plain = ModelFile("library", True)
    plain.add_child(ModelFile("disk", True))
    plain.get_children()[0].add_child(ModelFile("leaf.zip", False))
    template = plain._capture_local_template()
    assert template is not None
    pending = template._copy_local_template()
    assert visitor == pending
    assert leaf.seen is _read(pending) and leaf.seen is not _read(template)
