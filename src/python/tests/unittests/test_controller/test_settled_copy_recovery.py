from contextlib import nullcontext
from dataclasses import replace
from datetime import datetime
from unittest.mock import Mock

import pytest

from controller.controller_persist import ControllerPersist
from controller.move_copy_ownership import MoveCopyAttempt
from controller.placement_boundary import PlacementControls, PlacementFence
from controller.placement_commands import PlacementCommand, PlacementCommandScope
from controller.placement_completion import DownloadCompletion, commit_terminal_markers
from controller.retirement_journal import CopyRecoveryPermitUnavailable, PreparedCopyRecovery
from controller.scan import ScannerProcess
from controller.settled_copy_recovery import CopyRecoveryAdmission, CopyRecoveryPaths, CopyRecoveryState, SettledCopyRecovery
from model import ModelFile


@pytest.mark.parametrize(("change", "accept", "publish"), [
    ("peer-stop", True, True),
    ("scope-stop", False, False),
    ("explicit-stop", False, False),
    ("status-rollover", False, False),
    ("namespace", False, False),
    ("local-session", False, False),
    ("remote-session", True, False),
    ("new-receipt", True, False),
    ("fence", False, False),
    ("busy", False, False),
    ("lane", True, False),
])
def test_copy_recovery_admission_rejoins_exact_held_authority(change, accept, publish):
    root = "release"
    pair = "selected"
    scope = PlacementCommandScope.retry(root, pair, (root, "alias/" + root))
    file_id = ModelFile.build_file_id(root, pair)
    paths = CopyRecoveryPaths("/stage/release", "/final/release", "/stage/.marker", ("/stage", "/final"), [])
    controls = PlacementControls((), (), (), lambda *_: False)
    state = CopyRecoveryState((Mock(spec=ScannerProcess), "local"), (Mock(spec=ScannerProcess), "remote"),
                              [], True, (("local", 1), ("remote", 1)))
    fence = PlacementFence(scope, file_id, 0, (0, 0), lambda: change != "fence", nullcontext)
    admission = CopyRecoveryAdmission(paths, fence, lambda: state, lambda: nullcontext(controls), lambda: True)
    proof = Mock(spec=PreparedCopyRecovery)
    proof.namespace_is_current.return_value = change != "namespace"
    lane = Mock(spec=MoveCopyAttempt)
    lane.available.return_value = change != "lane"
    if change in ("scope-stop", "peer-stop"):
        target = ModelFile.build_file_id("alias/release/leaf", pair if change == "scope-stop" else "peer")
        controls = replace(controls, queued=(Mock(placement_command=PlacementCommand.capture("STOP", target, None)),))
    elif change == "explicit-stop":
        controls = replace(controls, stopped=lambda *_: True)
    elif change == "status-rollover":
        state = replace(state, statuses=[])
    elif change == "local-session":
        state = replace(state, local=(state.local[0], "new"))
    elif change == "remote-session":
        state = replace(state, remote=(state.remote[0], "new"))
    elif change == "new-receipt":
        state = replace(state, receipts=(("local", 2), ("remote", 1)))
    elif change == "busy":
        controls = None

    if change == "busy":
        with pytest.raises(CopyRecoveryPermitUnavailable):
            admission.accept(proof)
        with pytest.raises(CopyRecoveryPermitUnavailable), admission.authorize(proof, publishing_lane=lane):
            pytest.fail("busy permit yielded")
    else:
        assert admission.accept(proof) is accept
        with admission.authorize(proof, publishing_lane=lane) as authorized:
            assert (authorized is not None) is publish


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
