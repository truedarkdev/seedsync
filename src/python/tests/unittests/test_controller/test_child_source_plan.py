import os

import pytest

from controller.child_source_plan import ChildSourcePlan
from model import ModelError, ModelFile
from system import SystemFile


def make_directory(name, *children):
    root = SystemFile(name, sum(child.size for child in children), is_dir=True)
    for child in children:
        root.add_child(child)
    return root


def plan(remote, local, *, pair="chosen", active=None):
    return ChildSourcePlan(remote, local, root_path="release", pair_id=pair,
                           active=active if active is not None else {})


def identity(*parts, pair="chosen"):
    return ModelFile.build_file_id(os.path.join("release", *parts), pair)


def test_active_fallback_is_exact_and_never_completes_the_ancestor_scan():
    remote = make_directory("release", make_directory("nested", SystemFile("matched.bin", 100),
                                                       SystemFile("missing.bin", 100)))
    matched = SystemFile("matched.bin", 40)
    local = make_directory("release", make_directory("nested", matched))
    exact_active = SystemFile("nested/missing.bin", 100, is_staging=True)
    active = {
        identity("nested", "matched.bin"): SystemFile("nested/matched.bin", 99, is_staging=True),
        identity("nested", "missing.bin"): exact_active,
        identity("nested", "missing.bin", pair="peer"): SystemFile("nested/missing.bin", 75, is_staging=True),
        identity("nested", "orphan.bin"): SystemFile("nested/orphan.bin", 65, is_staging=True),
    }
    sources = plan(remote, local, active=active)
    assert not sources.covers_remote(remote, local)
    directory, *leaves = sources
    assert directory.parent_index == 0 and directory.descendant_index == 1
    assert {leaf.name: leaf.file_id for leaf in leaves} == {
        "matched.bin": identity("nested", "matched.bin"), "missing.bin": identity("nested", "missing.bin"),
    }
    by_name = {leaf.name: leaf for leaf in leaves}
    assert by_name["matched.bin"].local is matched
    assert by_name["missing.bin"].local is exact_active
    assert sources.covers_remote(by_name["missing.bin"].remote, exact_active)
    assert not sources.covers_remote(remote, local)
    assert not any(leaf.local for leaf in list(plan(remote, None, pair="unrelated", active=active)))


def test_breadth_first_children_preserve_scope_and_only_inherit_ancestral_collision():
    left = make_directory("left", make_directory("deeper", SystemFile("same.bin", 5)))
    right = make_directory("right", SystemFile("same.bin", 5))
    remote = make_directory("release", left, right)
    local_left = make_directory("left", make_directory("deeper", SystemFile("same.bin", 5)))
    local_left.has_staging_collision = True
    local = make_directory("release", local_left, make_directory("right", SystemFile("same.bin", 5)))
    inputs = list(plan(remote, local))
    assert {node.name for node in inputs[:2]} == {"left", "right"}
    assert inputs[-1].file_id == identity("left", "deeper", "same.bin")
    assert inputs[-1].ancestor_collision
    peer = next(node for node in inputs if node.file_id == identity("right", "same.bin"))
    assert not peer.ancestor_collision
    assert all(not node.ancestor_collision for node in inputs[:2])


def test_remote_content_coverage_and_render_each_consume_the_same_directory_read():
    class CountingDirectory(SystemFile):
        reads = 0

        def iter_children(self):
            self.reads += 1
            return super().iter_children()

    def tree():
        root = CountingDirectory("release", 0, is_dir=True)
        nested = CountingDirectory("nested", 0, is_dir=True)
        empty = CountingDirectory("empty", 0, is_dir=True)
        nested.add_child(SystemFile("zero.bin", 0))
        root.add_child(nested)
        root.add_child(empty)
        return root, nested, empty

    remote = tree()
    local = tree()
    sources = plan(remote[0], local[0])
    assert sources.covers_remote(remote[0], local[0])
    assert sources.has_remote_content(remote[0])
    for child in sources:
        assert sources.covers_remote(child.remote, child.local)
        assert sources.has_remote_content(child.remote) == (child.name != "empty")
    assert [root.reads for root in (*remote, *local)] == [1, 1, 1, 1, 1, 1]


def test_presentation_keeps_duplicate_source_facts_but_rendering_uses_the_last_entry():
    large, small = SystemFile("same.bin", 20), SystemFile("same.bin", 10)
    remote = SystemFile("release", 30, is_dir=True)
    remote.children.extend((large, small))
    local = make_directory("release", SystemFile("same.bin", 10))
    sources = plan(remote, local)
    assert not sources.covers_remote(remote, local)
    child, = sources
    assert child.remote is small
    assert sources.covers_remote(child.remote, child.local)


def test_scanned_type_mismatch_is_rejected_before_considering_active_fallback():
    remote = make_directory("release", SystemFile("payload.bin", 100))
    local = make_directory("release", make_directory("payload.bin"))
    with pytest.raises(ModelError, match="Mismatch in is_dir between child sources"):
        list(plan(remote, local, active={identity("payload.bin"): SystemFile("payload.bin", 80)}))
