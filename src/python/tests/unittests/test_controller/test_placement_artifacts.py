from unittest.mock import Mock, patch

import pytest

from controller.placement_artifacts import source_has_artifact, staging_artifacts_present


@pytest.mark.parametrize("suffix", [".lftp", ".lftp-pget-status", ".lftp.lftp-pget-status"])
def test_staging_companions_are_scoped_to_the_exact_leaf(tmp_path, suffix):
    source = str(tmp_path / "payload")
    (tmp_path / "payload").touch()
    assert staging_artifacts_present(source, include_source=True)
    (tmp_path / ("peer" + suffix)).touch()
    assert not staging_artifacts_present(source)
    (tmp_path / ("payload" + suffix)).touch()
    assert staging_artifacts_present(source)


def test_unreadable_checkpoint_is_not_absence():
    with patch("controller.placement_artifacts.os.lstat", side_effect=PermissionError()):
        assert staging_artifacts_present("selected")
        assert staging_artifacts_present("selected", include_source=True)


def test_directory_uses_remote_names_for_suffixes_but_never_follows_links(tmp_path):
    root = tmp_path / "folder"
    child = root / "nested"
    child.mkdir(parents=True)
    (child / "notes.lftp").touch()
    names = {"nested/notes", "nested/notes.lftp"}
    assert not source_has_artifact(str(tmp_path), str(root), names.__contains__)
    names.remove("nested/notes.lftp")
    assert source_has_artifact(str(tmp_path), str(root), names.__contains__)
    (child / "loop").symlink_to(root, target_is_directory=True)
    assert source_has_artifact(str(tmp_path), str(root), Mock(return_value=True))
