import json

import pytest

from controller.errors import ModelPageCursorError
from controller.model_query import (
    model_file_progress_presentation, prepare_model_root_updates, capture_model_page, capture_model_root_updates, render_model_records,
    resolve_scoped_model_file,
)
from model import Model, ModelFile
from web.serialize import SerializeModel


def _file(name, pair="pair-a", directory=False):
    file = ModelFile(name, directory)
    file.path_pair_id = pair
    return file


def _legacy_data(sse):
    return json.loads(next(line[6:] for line in sse.splitlines() if line.startswith("data: ")))


def test_scoped_command_lookup_refuses_ambiguous_children_without_searching_other_roots(monkeypatch):
    model = Model()
    selected = _file("root", directory=True)
    peer = _file("root", "pair-b", directory=True)
    child = _file("same.bin")
    selected.add_child(child)
    peer.add_child(_file("same.bin", "pair-b"))
    model.add_file(selected)
    model.add_file(peer)
    monkeypatch.setattr(model, "iter_files_by_id", lambda: pytest.fail("unexpected model root scan"))
    assert resolve_scoped_model_file(model, "pair-a", child.file_id, require_unique=True) is child
    selected.add_child(_file(child.name), _verified_unique=True)
    with pytest.raises(ModelPageCursorError, match="ambiguous"):
        resolve_scoped_model_file(model, "pair-a", child.file_id, require_unique=True)


def test_standing_queue_preserves_distinct_legacy_and_scoped_overrides():
    parent = _file("pending", directory=True)
    child = _file("unfinished.bin")
    parent.add_child(child)
    parent.transferred_size = 5
    parent.display_size_total = 17
    parent.display_transferred_size = 6
    model = Model([parent.file_id])
    model.add_file(parent)

    record, = render_model_records(capture_model_page(model, "pair-a", 4, None, None, None))["records"]
    event = SerializeModel.UpdateEvent(SerializeModel.UpdateEvent.Change.UPDATED, parent, parent)
    legacy = _legacy_data(SerializeModel().update_event(event, lambda file: model_file_progress_presentation(model, file)))
    old, new = legacy["old_file"], legacy["new_file"]
    assert list(record) == [*old, "child_count", "has_children"]
    assert (record["state"], new["state"], parent.state) == ("queued", "default", ModelFile.State.DEFAULT)
    assert (record["transferred_size"], record["display_size_total"], record["display_transferred_size"]) == (None, 17, 6)
    assert (old["transferred_size"], new["transferred_size"]) == (5, None)
    assert record["view"] == new["view"]
    assert new["view"]["visible_status"] == "queued"
    assert (new["view"]["total"], new["view"]["transferred"]) == (17, 6)
    assert record["children"] == [] and new["children"][0]["file_id"] == child.file_id


def test_prepared_patch_keeps_distinct_legacy_name_fallback_and_stale_identity(monkeypatch):
    requested = ModelFile.build_file_id("missing", "pair-a")
    stale = ModelFile.build_file_id("stale", "pair-a")
    lookalike = _file(requested, directory=True)
    leaf = _file("subfile")
    lookalike.add_child(leaf)
    owner = _file("stale", directory=True)
    peer = _file("peer", pair="pair-b")
    model = Model()

    root_ids = prepare_model_root_updates("pair-a", [requested, stale, leaf.file_id, "malformed", peer.file_id])
    for file in (lookalike, peer, owner):
        model.add_file(file)
    model.remove_file(stale)

    def repeated_lookup(_):
        raise AssertionError("root patch repeated exact membership lookup")

    monkeypatch.setattr(model, "has_root_file", repeated_lookup)
    patch, source = capture_model_root_updates(model, "pair-a", root_ids, requested)
    render_model_records(patch)
    assert source == {"source": "omitted"}
    assert patch["removed_file_ids"] == [stale]
    # Distinct exact and name-fallback request IDs can resolve the same row.
    assert [row["file_id"] for row in patch["records"]] == [lookalike.file_id, lookalike.file_id]
    assert (patch["model_version"], patch["_global_model_version"]) == (3, 4)
