from unittest.mock import Mock

import pytest

from controller.pending_folder import FolderEvidence, retains_activity, staged_partial_folders
from model import Model, ModelFile


def test_only_positive_absence_of_both_locations_is_conclusive(tmp_path):
    root = ModelFile("folder", True)
    stage, final = tmp_path / "stage", tmp_path / "final"
    resolver = Mock(return_value=("root", "root", stage, final))
    assert FolderEvidence.read(root, None) is FolderEvidence.UNKNOWN
    assert FolderEvidence.read(root, resolver) is FolderEvidence.ABSENT
    final.mkdir()
    assert FolderEvidence.read(root, resolver) is FolderEvidence.UNKNOWN
    stage.mkdir()
    assert FolderEvidence.read(root, resolver) is FolderEvidence.STAGED


@pytest.mark.parametrize("change", ["peer", "timestamp", "partial", "stop", "unchanged"])
def test_scoped_presentation_rechecks_the_current_row(tmp_path, change):
    model = Model()
    current = ModelFile("folder", True)
    current.path_pair_id = "selected"
    current.local_size = 1
    current.remote_size = 10
    current.complete_local_coverage = False
    model.add_file(current)
    resolver = Mock(return_value=("root", "root", tmp_path, tmp_path))
    selected = staged_partial_folders(model, {current.file_id}, lambda _: change != "peer", resolver)
    assert resolver.call_count == int(change != "peer")
    previous = ModelFile("folder", True)
    previous.path_pair_id = current.path_pair_id
    previous.state = ModelFile.State.DOWNLOADING
    previous.remote_size = 10
    previous.transferred_size = 9 if change == "partial" else 10
    if change == "timestamp":
        from datetime import datetime
        previous.remote_modified_timestamp = datetime(2020, 1, 1)
    assert retains_activity(previous, current, FolderEvidence.UNKNOWN, current.file_id in selected,
                            lambda path, pair: change == "stop") is (change == "unchanged")
    assert current.state == ModelFile.State.DEFAULT and not current.complete_local_coverage
