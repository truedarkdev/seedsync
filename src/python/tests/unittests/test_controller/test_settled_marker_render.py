"""Persisted descendant facts invalidate settled presentation when they change."""

import pytest
from unittest.mock import patch

from controller import ModelBuilder
from controller.child_renderer import ChildTransfers
from controller.root_renderer import RootRenderer
from tests.unittests.test_controller.test_paired_folder_render import folder, identity, leaf


def _setup():
    builder = ModelBuilder(publish_rendered_roots=False)
    builder.set_downloaded_files({identity(), identity("volume", "leaf.zip")})
    builder.set_final_move_succeeded_files({identity("volume", "leaf.zip")})
    builder.set_downloaded_timestamps({identity("volume", "leaf.zip"): 1700000010})
    builder.set_remote_files([folder()])
    builder.set_local_files([folder()])
    return builder


def test_stable_completed_markers_reuse_detached_children_with_fresh_root_checks():
    builder = _setup()
    old = builder.build_model().get_file(identity())
    expected = old.detached_snapshot()
    assert leaf(old).final_move_succeeded and leaf(old).downloaded_timestamp is not None
    leaf(old).local_size = 88
    leaf(old).final_move_succeeded = False
    checked = []
    render = RootRenderer.render

    def track(self, selected, *args, **kwargs):
        checked.append(selected.file_id)
        return render(self, selected, *args, **kwargs)

    with patch.object(ChildTransfers, "write_row", side_effect=AssertionError("stable history rendered again")), \
            patch.object(RootRenderer, "render", track):
        for unknown in (False, True, False):
            builder.set_unknown_local_path_pair_ids({"one"} if unknown else set())
            builder.set_local_files([folder()])
            builder.set_remote_files([folder()])
            builder.request_rebuild()
            current = builder.build_model().get_file(identity())
            assert current == expected and leaf(current) is not leaf(old)
            assert leaf(current).parent.parent is current
            assert current.complete_local_coverage and current.transferred_size == 6
    assert checked == [identity()] * 3


@pytest.mark.parametrize("change", ["marker", "final", "date", "date_remove", "stop", "local", "remote",
                                    "absent", "collision", "active", "add_marker"])
def test_changed_history_or_scan_reprojects_against_current_facts(change):
    def run(warmed):
        builder = _setup()
        if warmed:
            builder.build_model()
        key = identity("volume", "leaf.zip")
        if change == "marker":
            builder.set_downloaded_files({identity()})
        elif change == "final":
            builder.set_final_move_succeeded_files(set())
        elif change == "date":
            builder.set_downloaded_timestamps({key: 1700000055})
        elif change == "date_remove":
            builder.set_downloaded_timestamps({})
        elif change == "stop":
            builder.set_stopped_files({key})
        elif change == "local":
            builder.set_local_files([folder(3)])
        elif change == "remote":
            builder.set_remote_files([folder(8)])
        elif change == "absent":
            builder.set_local_files([])
        elif change == "collision":
            changed = folder()
            leaf(changed).has_staging_collision = True
            builder.set_local_files([changed])
        elif change == "active":
            builder.set_active_files([folder(1)])
        else:
            builder.set_downloaded_files({identity(), key, identity("volume")})
        builder.request_rebuild()
        writes = []
        write = ChildTransfers.write_row

        def track(self, *args, **kwargs):
            writes.append(True)
            return write(self, *args, **kwargs)

        with patch.object(ChildTransfers, "write_row", track):
            row = builder.build_model().get_file(identity())
        assert writes
        return row

    assert run(True) == run(False)


@pytest.mark.parametrize("change", ["none", "session", "expired", "missing", "replaced", "unreconciled", "settled"])
def test_scoped_templates_require_current_proof_on_every_refresh(change):
    builder = _setup()
    local = folder()
    builder.set_local_files([local])
    builder.adopt_local_root_scan_sources({identity(): (local, "scan", 8)})
    builder.set_unknown_local_path_pair_ids({"one"})
    cut = dict(local_scan_session="scan", local_scan_generation=8,
               local_scan_scope_tokens={"one": ("scan", 8, 8)}, reconciled_remote_path_pair_ids={"one"})
    expected = builder.build_model(**cut).get_file(identity())
    if change == "session":
        cut["local_scan_session"] = "other"
    elif change == "expired":
        cut["local_scan_scope_tokens"] = {"one": ("scan", 9, 9)}
    elif change == "missing":
        cut["local_scan_scope_tokens"] = {}
    elif change == "unreconciled":
        cut["reconciled_remote_path_pair_ids"] = set()
    elif change == "replaced":
        builder.set_local_files([folder(2)])
    elif change == "settled":
        builder.set_unknown_local_path_pair_ids(set())
    writes = []
    write = ChildTransfers.write_row

    def track(self, *args, **kwargs):
        writes.append(True)
        return write(self, *args, **kwargs)

    builder.request_rebuild()
    with patch.object(ChildTransfers, "write_row", track):
        current = builder.build_model(**cut).get_file(identity())
    assert bool(writes) == (change != "none")
    if change == "replaced":
        assert leaf(current).local_size == 2 and not current.complete_local_coverage
    else:
        assert current == expected and leaf(current) is not leaf(expected)


def test_render_clone_isolates_runtime_and_falls_back_for_mutable_values():
    builder = _setup()
    original = builder.build_model().get_file(identity())
    row = original.copy_render_tree()
    leaf(row).transferred_size = 1
    assert leaf(original).transferred_size == 6 and leaf(row).parent.parent is row
    leaf(original).corrupt_chunks = [1, 2]
    with patch.object(original.__class__, "detached_snapshot", autospec=True,
                      side_effect=original.__class__.detached_snapshot) as fallback:
        row = original.copy_render_tree()
        fallback.assert_called_once_with(original)
    assert row == original and leaf(row).parent.parent is row
