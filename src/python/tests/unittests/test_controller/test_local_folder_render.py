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


@pytest.mark.parametrize("partial", [False, True])
def test_unrelated_folder_updates_leave_settled_rows_untouched(partial):
    from controller.root_renderer import RootRenderer

    builder = ModelBuilder(publish_rendered_roots=False)
    first, second = folder("first"), folder("second")
    key = ModelFile.build_file_id("first", "one")
    builder.set_downloaded_files({key})
    builder.set_downloaded_timestamps({key: 1700000000})
    builder.set_local_files([first, second])
    baseline = builder.build_model().get_file(key)
    expected = baseline.detached_snapshot()
    baseline.explicitly_stopped = True
    next(baseline.iter_children()).local_size = 987
    calls = []
    render = RootRenderer.render

    def observe(self, selected, *args, **kwargs):
        calls.append(selected.file_id)
        return render(self, selected, *args, **kwargs)

    current = [folder("first"), folder("second", 9)]
    with patch.object(RootRenderer, "render", observe):
        if partial:
            staged = builder.build_authoritative_pair_roots("one", current, [], set())
            assert staged is not None
            model = staged.model
        else:
            builder.set_local_files(current)
            model = builder.build_model()
    assert model.tree_file_count == 4
    row = model.get_file(key)
    assert row == expected and row is not baseline
    assert next(row.iter_children()).parent is row
    assert calls == [ModelFile.build_file_id("second", "one")]


@pytest.mark.parametrize("change", ["finalized", "timestamp", "downloaded", "failed", "stop", "unknown", "extracted"])
def test_cached_local_folder_cannot_hide_root_lifecycle_changes(change):
    source = folder("first")
    key = ModelFile.build_file_id("first", "one")

    def read(warmed):
        builder = ModelBuilder(publish_rendered_roots=not warmed)
        builder.set_local_files([source])
        if warmed:
            builder.build_model()
        if change == "finalized":
            builder.set_final_move_succeeded_files({key})
        elif change == "timestamp":
            builder.set_downloaded_timestamps({key: 1700000000})
        elif change == "downloaded":
            builder.set_downloaded_files({key})
        elif change == "failed":
            builder.set_move_failed_files({key})
        elif change == "stop":
            builder.set_stopped_files({key})
        elif change == "unknown":
            builder.set_unknown_local_path_pair_ids({"one"})
        else:
            builder.set_extracted_files({key})
        builder.request_rebuild()
        return builder.build_model().get_file(key)

    assert read(True) == read(False)


@pytest.mark.parametrize("observer", ["off", "enabled", "raises"])
def test_unrelated_update_uses_the_same_folder_with_optional_render_diagnostics(observer, monkeypatch):
    from time import monotonic, sleep
    from common.breadcrumb_trace import BreadcrumbTraceCollector
    from controller.root_renderer import RootRenderer

    collector = BreadcrumbTraceCollector(lambda: True, max_entries=32, policy={
        "default": "off", "rules": {"model.publication": "info", "scan.authority": "info"},
    })
    builder = ModelBuilder(publish_rendered_roots=False)
    key = ModelFile.build_file_id("first", "one")
    builder.set_local_files([folder("first")])
    before = builder.build_model().get_file(key)
    called = []
    emitter = collector.create_emitter()
    record = emitter.record

    def observe(*args, **kwargs):
        if args[1] == "local_folders_reused":
            called.append(args[2])
            if observer == "raises":
                raise OSError("collector unavailable")
        return record(*args, **kwargs)

    try:
        if observer != "off":
            monkeypatch.setattr(emitter, "record", observe)
            builder.set_stop_resume_trace_breadcrumb(emitter)
        builder.request_rebuild()
        with patch.object(RootRenderer, "render", side_effect=AssertionError("repeated folder work")):
            current = builder.build_model(diagnostic_target_root_ids=(key,)).get_file(key)
        assert current == before and current is not before
        assert called == ([] if observer == "off" else [{"count": 1, "build": "full"}])
        if observer == "enabled":
            deadline = monotonic() + 2
            while monotonic() < deadline:
                records = collector.snapshot()["entries"]
                if any(r["message"] == "local_folders_reused" for r in records) and any(
                        r["message"] == "input_arbitration_witness" and r["details"]["phase"] == "root_fill"
                        for r in records):
                    break
                sleep(.01)
            else:
                pytest.fail("missing folder or source observation")
            assert "first" not in repr(records)
    finally:
        collector.close()


def test_mutation_of_the_same_local_source_object_forces_a_fresh_render():
    builder = ModelBuilder(publish_rendered_roots=False)
    source = folder("first")
    key = ModelFile.build_file_id("first", "one")
    builder.set_local_files([source])
    builder.build_model()
    child = next(source.iter_children())
    child.is_staging = True
    builder.request_rebuild()
    fresh = ModelBuilder()
    fresh.set_local_files([source])
    from controller.root_renderer import RootRenderer
    calls = []
    render = RootRenderer.render

    def observe(self, selected, *args, **kwargs):
        calls.append(selected.file_id)
        return render(self, selected, *args, **kwargs)

    with patch.object(RootRenderer, "render", observe):
        row = builder.build_model().get_file(key)
    assert calls == [key] and row == fresh.build_model().get_file(key)
