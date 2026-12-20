"""An unrelated refresh must not re-render the contents of settled local folders."""

from unittest.mock import patch

import pytest

from controller import ModelBuilder
from controller.child_renderer import ChildRenderer
from model import ModelFile
from system import SystemFile


def folder(name, size=6):
    node = SystemFile(name, size, True)
    node.path_pair_id = "one"
    node.add_child(SystemFile("leaf.zip", size))
    return node


def test_local_folder_rebuild_reuses_only_unchanged_children_without_aliasing():
    builder = ModelBuilder(publish_rendered_roots=False)
    first, second = folder("first"), folder("second")
    builder.set_local_files([first, second])
    key = ModelFile.build_file_id("first", "one")
    original = builder.build_model().get_file(key)
    child, = original.iter_children()
    assert original.is_extractable
    child.local_size = 987
    calls = []
    render = ChildRenderer.render

    def observe(self, row, *args, **kwargs):
        calls.append(row.name)
        return render(self, row, *args, **kwargs)

    builder.set_local_files([first, folder("second", 9)])
    with patch.object(ChildRenderer, "render", observe):
        model = builder.build_model()
    assert calls == ["second"]
    assert model.tree_file_count == 4
    current = model.get_file(key)
    leaf, = current.iter_children()
    assert leaf is not child and leaf.parent is current
    assert leaf.local_size == 6 and current.is_extractable


@pytest.mark.parametrize("change", ["stop", "timestamp", "downloaded", "final", "remote", "source", "clear"])
def test_local_snapshot_cannot_hide_a_new_input(change):
    source = folder("first")
    key = ModelFile.build_file_id("first/leaf.zip", "one")
    before = ModelBuilder(publish_rendered_roots=False)
    before.set_local_files([source])
    before.build_model()

    def apply(builder):
        builder.set_local_files([folder("first", 11) if change == "source" else source])
        if change == "stop":
            builder.set_stopped_files({key})
        elif change == "timestamp":
            builder.set_downloaded_timestamps({key: 1700000000})
        elif change == "downloaded":
            builder.set_downloaded_files({key})
        elif change == "final":
            builder.set_final_move_succeeded_files({key})
        elif change == "remote":
            builder.set_remote_files([source])
        builder.request_rebuild()
        return builder.build_model().get_file(ModelFile.build_file_id("first", "one"))

    if change == "clear":
        before.clear()
    fresh = ModelBuilder()
    assert apply(before) == apply(fresh)
