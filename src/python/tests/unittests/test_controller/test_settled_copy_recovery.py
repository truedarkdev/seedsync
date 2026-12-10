from contextlib import nullcontext
from datetime import datetime

import pytest

from controller.controller_persist import ControllerPersist
from controller.placement_boundary import PlacementFence
from controller.placement_commands import PlacementCommandScope
from controller.placement_completion import DownloadCompletion, commit_terminal_markers
from controller.settled_copy_recovery import SettledCopyRecovery
from model import ModelFile


@pytest.mark.parametrize(("outcome", "prior_move", "expected_move", "retain_resume"), [
    (DownloadCompletion.LOCAL, True, False, True),
    (DownloadCompletion.PLACED, False, True, False),
    (DownloadCompletion.ALREADY_PLACED, True, True, False),
    (DownloadCompletion.ALREADY_PLACED, False, False, False),
])
def test_terminal_marker_rules(outcome, prior_move, expected_move, retain_resume):
    persist = ControllerPersist()
    file_id = ModelFile.build_file_id("selected", "pair-a")
    peer_id = ModelFile.build_file_id("peer", "pair-a")
    persist.resume_source_identities = {file_id: (1, 2), peer_id: (3, 4)}
    persist.final_move_succeeded_file_names = {peer_id}
    if prior_move:
        persist.final_move_succeeded_file_names.add(file_id)

    assert commit_terminal_markers(persist, file_id, outcome)
    assert not commit_terminal_markers(persist, file_id, outcome)
    assert persist.downloaded_file_names == {file_id}
    assert persist.final_move_succeeded_file_names == ({file_id, peer_id} if expected_move else {peer_id})
    assert (file_id in persist.resume_source_identities) is retain_resume
    assert persist.resume_source_identities[peer_id] == (3, 4)


def test_committed_copy_projects_once_and_never_uses_a_stale_lifecycle():
    owner = SettledCopyRecovery()
    persist = ControllerPersist()
    current = {"one", "two"}

    def fence(name):
        file_id = ModelFile.build_file_id(name, "pair-a")
        scope = PlacementCommandScope.retry(name, "pair-a", (name,))
        return PlacementFence(scope, file_id, 0, (0, 0), lambda: name in current, nullcontext)

    first, superseded = fence("one"), fence("two")
    peer = ModelFile.build_file_id("peer", "pair-b")
    completed = datetime(2026, 1, 1)
    persist.move_failure_counts = {first.child_id: 1, peer: 2}
    persist.extracted_file_names = {first.child_id, peer}
    persist.resume_source_identities = {first.child_id: (1, 2), peer: (3, 4)}

    assert owner.commit(persist, first, lambda: completed)
    assert not owner.commit(persist, first, datetime.now)
    assert owner.commit(persist, superseded, lambda: completed)
    assert owner.projection_due
    current.remove("two")
    assert tuple(projection.fence for projection in owner.take_projection(persist)) == (first,)
    assert not owner.projection_due and not owner.take_projection(persist)
    assert persist.downloaded_timestamps[first.child_id] == completed.timestamp()
    assert persist.move_failure_counts == {peer: 2}
    assert persist.extracted_file_names == {peer}
    assert persist.resume_source_identities == {peer: (3, 4)}

    owner.close()
    assert not owner.commit(persist, fence("closed"), datetime.now)
