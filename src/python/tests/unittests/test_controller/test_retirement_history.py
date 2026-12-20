"""A render scoped to a peer must not turn a settled file into new work."""

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from controller.placement_paths import PlacementPaths, RetirementJournals
from controller.retirement_history import RetirementHistory
from controller.retirement_journal import marker_path
from model import Model, ModelFile
from system import SystemFile


@pytest.mark.parametrize("change", ["peer", "journal", "local", "remote", "pending", "failed", "unready", "stopped"])
def test_scoped_render_preserves_only_unchanged_checked_history(tmp_path, change):
    row = ModelFile("placed", False)
    row.path_pair_id = "other"
    row.state = ModelFile.State.DOWNLOADED
    row.local_present = True
    row.local_size = 8
    model = Model()
    model.add_file(row)
    key = row.file_id
    config = str(tmp_path / "settings.cfg")
    path = Path(marker_path(config, key, ""))
    path.write_bytes(b"old")
    journals = RetirementJournals(PlacementPaths({}, {}, None, None, None, config, None), set())
    local = SystemFile(row.name, 8, mtime_ns=42)
    ready = {"other", "active"}
    candidate = SimpleNamespace(
        new_model=model, allows=Mock(return_value=True), local_source=Mock(return_value=("final", 42)),
        folders=SimpleNamespace(controller=SimpleNamespace()), source_roots=Mock(return_value=(None, local)),
        evidence=SimpleNamespace(local_pairs=ready, remote_pairs=ready),
    )
    history = RetirementHistory()

    def discover(pending=(), failed=()):
        return history.discover(journals, candidate, {key}, pending=set(pending), failed=set(failed), downloaded={key})

    assert discover() == {key}
    history.checked_local(key)
    assert not discover()
    candidate.allows.return_value = False
    candidate.local_source.side_effect = AssertionError("an unrelated render has no new placement evidence")
    if change == "journal":
        replacement = tmp_path / "new"
        replacement.write_bytes(b"old")
        replacement.replace(path)
    elif change == "local":
        candidate.source_roots.return_value = (None, SystemFile(row.name, 8, mtime_ns=42))
    elif change == "remote":
        candidate.source_roots.return_value = (SystemFile(row.name, 8), local)
    elif change == "unready":
        ready.remove("other")
    elif change == "stopped":
        row.explicitly_stopped = True

    expected = set() if change == "peer" else {key}
    assert discover([key] if change == "pending" else [], [key] if change == "failed" else []) == expected
    candidate.allows.return_value = True
    candidate.local_source.side_effect = None
    assert discover() == expected
