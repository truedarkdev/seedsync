"""An unsettled pair still rechecks its current root and scan authority on every pass."""

from unittest.mock import patch

import pytest

from controller import local_folder_rows
from controller.child_renderer import ChildTransfers
from system import SystemFile
from controller.root_renderer import RootRenderer
from tests.unittests.test_controller.test_paired_folder_render import folder, identity, leaf
from tests.unittests.test_controller.test_settled_marker_render import _setup


def _unsettled():
    builder = _setup()
    local = builder.get_local_source_root(identity())
    remote = builder.get_remote_source_root(identity())
    assert local is not None and remote is not None
    builder.set_unknown_local_path_pair_ids({"one"})
    return builder, local, remote


def test_repeated_unsettled_pair_rebuilds_root_without_reprojecting_same_children():
    builder, _, _ = _unsettled()
    opts = dict(local_scan_session="current", local_scan_generation=8,
                local_scan_scope_tokens={"one": ("current", 8, 8)}, reconciled_remote_path_pair_ids={"one"})
    first = builder.build_model(**opts).get_file(identity())
    expected = first.detached_snapshot()
    leaf(first).local_size = 100
    with patch.object(ChildTransfers, "write_row", side_effect=AssertionError("reprojected unchanged child")), \
            patch.object(RootRenderer, "render", autospec=True, side_effect=RootRenderer.render) as render:
        for _ in range(2):
            builder.request_rebuild()
            current = builder.build_model(**opts).get_file(identity())
            assert current == expected and current is not first
            assert leaf(current) is not leaf(first)
            assert leaf(current).parent.parent is current
            assert builder.unknown_local_path_pair_ids_snapshot() == {"one"}
            assert not builder.has_current_local_root_scan_proof(identity(), "current", 8)
        assert render.call_count == 2


@pytest.mark.parametrize("change", ["absent", "local", "remote", "timestamp", "stop", "active", "incomplete",
                                    "marker", "collision", "different_session", "different_generation", "scope", "unreconciled", "proven", "settled"])
def test_unsettled_projection_cannot_outlive_inputs_or_substitute_for_current_scans(change):
    def run(warmed):
        builder, local, remote = _unsettled()
        opts = dict(local_scan_session="current", local_scan_generation=8,
                    local_scan_scope_tokens={"one": ("current", 8, 8)}, reconciled_remote_path_pair_ids={"one"})
        if warmed:
            builder.build_model(**opts)
            builder.request_rebuild()
            builder.build_model(**opts)
        if change == "absent":
            builder.set_local_files([])
        elif change == "local":
            builder.set_local_files([folder(1)])
        elif change == "remote":
            builder.set_remote_files([folder(9)])
        elif change == "timestamp":
            builder.set_downloaded_timestamps({identity("volume", "leaf.zip"): 1700000012})
        elif change == "stop":
            builder.set_stopped_files({identity("volume", "leaf.zip")})
        elif change == "active":
            builder.set_active_files([folder(1)])
        elif change == "incomplete":
            builder.set_local_files([local.copy(incomplete=True)])
        elif change == "marker":
            builder.set_downloaded_files(set())
        elif change == "collision":
            leaf(local).has_staging_collision = True
        elif change == "different_session":
            opts["local_scan_session"] = "next"
        elif change == "different_generation":
            opts["local_scan_generation"] = 9
        elif change == "scope":
            opts["local_scan_scope_tokens"] = {"one": ("current", 8, 7)}
        elif change == "unreconciled":
            opts["reconciled_remote_path_pair_ids"] = set()
        elif change == "proven":
            builder.adopt_local_root_scan_sources({identity(): (local, "current", 8)})
        elif change == "settled":
            builder.set_unknown_local_path_pair_ids(set())
        builder.request_rebuild()
        with patch.object(ChildTransfers, "write_row", autospec=True, side_effect=ChildTransfers.write_row) as write:
            current = builder.build_model(**opts)
            assert write.call_count
        return current.get_file(identity()), current.tree_file_count, builder.unknown_local_path_pair_ids_snapshot()

    assert run(True) == run(False)


@pytest.mark.parametrize("change", ["stable", "replaced", "marked", "staging", "settled", "lost", "remote"])
def test_local_only_refresh_never_supplies_completion_or_skips_a_changed_row(change):
    def run(warmed):
        builder, local, _ = _unsettled()
        builder.set_remote_files([])
        builder.set_downloaded_files(set())
        builder.set_final_move_succeeded_files(set())
        builder.set_downloaded_timestamps({})
        opts = dict(local_scan_session="current", local_scan_generation=8,
                    reconciled_remote_path_pair_ids={"one"})
        if warmed:
            before = builder.build_model(**opts).get_file(identity())
            leaf(before).transferred_size = 99
        if change == "replaced":
            # Adopting an equal value under another object still ends reuse.
            builder.set_local_files([])
            builder.set_local_files([folder()])
            assert builder.get_local_source_root(identity()) is not local
        elif change == "marked":
            builder.set_downloaded_files({identity("volume", "leaf.zip")})
        elif change == "staging":
            leaf(local).is_staging = True
        elif change == "settled":
            builder.set_unknown_local_path_pair_ids(set())
        elif change == "lost":
            builder.set_local_files([])
        elif change == "remote":
            builder.set_remote_files([folder()])
        builder.request_rebuild()
        with patch.object(ChildTransfers, "write_row", autospec=True, side_effect=ChildTransfers.write_row) as write, \
                patch.object(RootRenderer, "render", autospec=True, side_effect=RootRenderer.render) as render:
            model = builder.build_model(**opts)
            if change == "lost":
                assert not model.has_root_file(identity())
                return None
            assert render.call_count == 1
            assert bool(write.call_count) == (not warmed or change != "stable")
        row = model.get_file(identity())
        if change == "stable":
            assert not row.remote_present and not row.complete_local_coverage
            assert row.transferred_size is None and leaf(row).transferred_size is None
            assert leaf(row).parent.parent is row
            assert builder.unknown_local_path_pair_ids_snapshot() == {"one"}
        return row, model.tree_file_count

    assert run(True) == run(False)


@pytest.mark.parametrize("mutate", [False, True])
def test_new_generation_rechecks_every_row_and_only_keeps_equal_comparison_data(mutate):
    builder, local, _ = _unsettled()
    opts = dict(local_scan_session="current", local_scan_generation=8,
                reconciled_remote_path_pair_ids={"one"})
    previous = builder.build_model(**opts).get_file(identity())
    if mutate:
        local.add_child(SystemFile("extra", 3))
    opts["local_scan_generation"] = 9
    builder.request_rebuild()
    with patch.object(ChildTransfers, "write_row", autospec=True, side_effect=ChildTransfers.write_row) as write, \
            patch.object(local_folder_rows, "_snapshot", wraps=local_folder_rows._snapshot) as snapshot:
        current = builder.build_model(**opts).get_file(identity())
        assert write.call_count
        assert bool(snapshot.call_count) == mutate
    assert current.child_count == previous.child_count + int(mutate)
    assert not builder.has_current_local_root_scan_proof(identity(), "current", 9)
    builder.request_rebuild()
    again = builder.build_model(**opts).get_file(identity())
    assert again == current and leaf(again) is not leaf(current)
