from unittest.mock import Mock

from controller.delete.auto_purge import AutoPurgeCandidates, eligible_for_purge
from model import ModelDiff, ModelError, ModelFile


def _file(pair, name="selected"):
    file = ModelFile(name, False)
    file.path_pair_id = pair
    file.local_size = 0
    return file


def test_partial_authority_does_not_visit_unrelated_waiters_or_lose_backlog_retries():
    pending = AutoPurgeCandidates()
    roots = [_file("peer", f"file-{index}") for index in range(256)]
    selected = _file("current")
    pending.observe([ModelDiff(ModelDiff.Change.ADDED, None, f) for f in [selected, *roots]], lambda _: True)
    lookup = Mock(return_value=selected)
    assert not list(pending.ready(set(), lookup, lambda _: True))
    lookup.assert_not_called()
    dispatched = []
    for file in pending.ready({"current"}, lookup, lambda _: True):
        dispatched.append(file)
        pending.defer(file.path_pair_id, file.file_id)
    assert dispatched == [selected]
    lookup.assert_called_once_with(selected.file_id)
    assert pending.pending("current") == {selected.file_id}
    assert pending.pending("peer") == {f.file_id for f in roots}


def test_removed_and_replaced_candidates_lose_their_eligibility():
    pending = AutoPurgeCandidates()
    file = _file(None)
    pending.defer(None, file.file_id)
    pending.observe([ModelDiff(ModelDiff.Change.REMOVED, file, None)], lambda _: True)
    assert not pending
    pending.defer(None, file.file_id)
    assert not list(pending.ready({None}, lambda _: _file("other"), lambda _: True))
    pending.defer(None, file.file_id)
    assert not list(pending.ready({None}, Mock(side_effect=ModelError("gone")), lambda _: True))
    pending.defer(None, file.file_id)
    assert not list(pending.ready({None}, lambda _: file, lambda _: False))
    assert not pending


def test_nonempty_and_tracked_files_are_never_candidates():
    file = _file("selected")
    marker = Mock(return_value=False)
    file.local_size = 10
    assert not eligible_for_purge(file, marker, marker, set())
    marker.assert_not_called()
    file.local_size = 0
    assert eligible_for_purge(file, marker, marker, set())
    assert not eligible_for_purge(file, marker, marker, {file.file_id})
    assert not eligible_for_purge(file, marker, lambda *_: True, set())
