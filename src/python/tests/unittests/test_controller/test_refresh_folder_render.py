"""An incomplete pair refresh can still render unchanged Final descendants."""

from unittest.mock import patch

import pytest

from controller import ModelBuilder
from controller.child_renderer import ChildTransfers
from controller.root_renderer import RootRenderer
from tests.unittests.test_controller.test_paired_folder_render import folder, identity, leaf


def _builder(paired, *, unknown=False):
    builder = ModelBuilder(publish_rendered_roots=False)
    builder.set_downloaded_files({identity()})
    builder.set_final_move_succeeded_files({identity()})
    builder.set_local_files([folder()])
    if paired:
        builder.set_remote_files([folder()])
    if unknown:
        builder.set_unknown_local_path_pair_ids({"one"})
    return builder


@pytest.mark.parametrize("paired", [True, False])
def test_refresh_reuses_only_proven_descendants_and_keeps_scan_state(paired):
    builder = _builder(paired)
    first = builder.build_model().get_file(identity())
    expected = first.detached_snapshot()
    leaf(first).local_size = 99
    roots = []
    render = RootRenderer.render

    def track(self, selected, *args, **kwargs):
        roots.append(selected.file_id)
        return render(self, selected, *args, **kwargs)

    with patch.object(RootRenderer, "render", track), patch.object(
            ChildTransfers, "write_row", side_effect=AssertionError("reprojected stable children")):
        for unknown in (True, True, False):
            builder.set_unknown_local_path_pair_ids({"one"} if unknown else set())
            builder.request_rebuild()
            model = builder.build_model()
            assert model.tree_file_count == 3
            current = model.get_file(identity())
            assert current == expected and leaf(current) is not leaf(first)
            assert leaf(current).parent.parent is current
            assert builder.unknown_local_path_pair_ids_snapshot() == ({"one"} if unknown else set())
    assert roots == ([identity()] * 3 if paired else [])


@pytest.mark.parametrize("paired", [True, False])
@pytest.mark.parametrize("change", ["absent", "replace", "stop", "incomplete", "active", "collision", "timestamp"])
def test_refresh_preserves_real_replacements_and_lifecycle_changes(paired, change):
    def read(warmed):
        builder = _builder(paired)
        if warmed:
            builder.build_model()
        builder.set_unknown_local_path_pair_ids({"one"})
        if change == "absent":
            builder.set_local_files([])
        elif change == "replace":
            builder.set_local_files([folder(2)])
        elif change == "stop":
            builder.set_stopped_files({identity("volume", "leaf.zip")})
        elif change == "incomplete":
            builder.set_local_files([folder().copy(incomplete=True)])
        elif change == "active":
            builder.set_active_files([folder(3)])
        elif change == "collision":
            updated = folder()
            leaf(updated).has_staging_collision = True
            builder.set_local_files([updated])
        else:
            builder.set_downloaded_timestamps({identity(): 1700000012})
        builder.request_rebuild()
        model = builder.build_model()
        return model.tree_file_count, model.get_file(identity()) if model.has_root_file(identity()) else None

    assert read(True) == read(False)


@pytest.mark.parametrize("paired", [True, False])
@pytest.mark.parametrize("replacement", [True, False])
def test_refresh_never_seeds_a_template_from_incomplete_authority(paired, replacement):
    builder = _builder(paired, unknown=not replacement)
    if replacement:
        builder.build_model()
        builder.set_unknown_local_path_pair_ids({"one"})
        builder.set_local_files([folder(7)])
        if paired:
            builder.set_remote_files([folder(7)])
        builder.request_rebuild()
    builder.build_model()
    builder.set_unknown_local_path_pair_ids(set())
    builder.request_rebuild()
    calls = []
    write = ChildTransfers.write_row

    def track(self, *args, **kwargs):
        calls.append(True)
        return write(self, *args, **kwargs)

    with patch.object(ChildTransfers, "write_row", track):
        builder.build_model()
    assert calls
