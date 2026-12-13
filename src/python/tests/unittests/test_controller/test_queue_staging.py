import os

import pytest

from common import Constants
from controller.queue_staging import roots_absent


pytestmark = pytest.mark.skipif(os.name != "posix", reason="requires descriptor-relative lookups")


@pytest.mark.parametrize("side", ["stage", "final"])
@pytest.mark.parametrize("suffix", ["", Constants.LFTP_TEMP_FILE_SUFFIX, ".lftp-pget-status",
                                    Constants.LFTP_TEMP_FILE_SUFFIX + ".lftp-pget-status"])
def test_empty_root_rejects_all_checkpoint_names(tmp_path, side, suffix):
    stage, final = tmp_path / "stage", tmp_path / "final"
    stage.mkdir()
    final.mkdir()
    assert roots_absent(str(stage), str(final), "folder")
    (tmp_path / side / ("folder" + suffix)).touch()
    assert not roots_absent(str(stage), str(final), "folder")


def test_empty_root_requires_the_same_named_parent(tmp_path, monkeypatch):
    stage, final = tmp_path / "stage", tmp_path / "final"
    stage.mkdir()
    final.mkdir()
    assert not roots_absent(str(stage), str(final), "../folder")
    link = tmp_path / "link"
    link.symlink_to(stage, target_is_directory=True)
    assert not roots_absent(str(link), str(final), "folder")
    original = os.lstat
    moved = tmp_path / "moved"

    def substitute(path, *args, **kwargs):
        if path == str(stage) and not moved.exists():
            stage.rename(moved)
            stage.mkdir()
            (stage / "folder").touch()
        return original(path, *args, **kwargs)

    monkeypatch.setattr(os, "lstat", substitute)
    assert not roots_absent(str(stage), str(final), "folder")
    assert moved.is_dir()
