"""Exercise Retry Move's interpretation of local and nested bind mount roots."""

import os

import pytest

from controller.storage_geometry import retry_root_layout_is_disjoint, retry_root_logical_scopes


@pytest.mark.skipif(os.name != "posix", reason="uses Linux mount backing coordinates")
def test_retry_root_requires_unambiguous_stage_and_final_coordinates(tmp_path):
    final = tmp_path / "final"
    stage = final / "incomplete"
    peer = tmp_path / "peer"
    stage.mkdir(parents=True)
    peer.mkdir()
    names = (str(stage), str(final))
    device = tmp_path.stat().st_dev
    key = f"{os.major(device)}:{os.minor(device)}"
    mounts = [(key, "/backing", str(tmp_path))]
    assert retry_root_layout_is_disjoint("target", *names, (str(peer),), mounts)
    assert retry_root_logical_scopes("target", *names) == ("target", "incomplete/target")
    assert not retry_root_layout_is_disjoint("incomplete", *names, (), mounts)

    stage_alias = tmp_path / "stage-alias"
    stage_alias.symlink_to(stage, target_is_directory=True)
    assert not retry_root_layout_is_disjoint("target", str(stage_alias), str(final), (), mounts)

    # A bind installed at a different logical title inside this pair can
    # expose nested files of the selected target under that alternate title.
    bound_sibling = final / "alternate-title"
    bound_sibling.mkdir()
    nested_bind = (key, "/backing/final/target", str(bound_sibling))
    assert not retry_root_layout_is_disjoint("target", *names, (), [*mounts, nested_bind])
