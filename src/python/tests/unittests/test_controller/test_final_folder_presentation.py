from datetime import datetime

import pytest

from controller.final_folder_presentation import FinalFolderPresentationHolds
from controller.placement_completion import MoveBinding, MoveFence, MovePublicationScope
from model import ModelFile
from system import SystemFile


ROOT_NAME = "folder"
PAIR_ID = "selected"
FENCE = MoveFence(PAIR_ID, ROOT_NAME, 4, 17)
BINDING = MoveBinding(2, 7, "/final", "/stage")
STAMP = datetime(2026, 1, 1)


class LocalScanEvidence:
    session_token = "session"
    current_fence = FENCE
    completed_generation = FENCE[2]

    def awaits_post_move_scan(self, pair_id, root_name, generation, token):
        return self.current_fence == (pair_id, root_name, generation, token)

    def has_root_move_invalidation(self, pair_id, root_name):
        return self.current_fence is not None and self.current_fence[:2] == (pair_id, root_name)

    def completed_pair_token(self, pair_id):
        assert pair_id == PAIR_ID
        return self.session_token, self.completed_generation


def root(pair_id, state=ModelFile.State.DEFAULT):
    row = ModelFile(ROOT_NAME, True)
    row.path_pair_id = pair_id
    row.remote_present = True
    row.remote_size = 100
    row.remote_modified_timestamp = STAMP
    row.state = state
    row.complete_local_coverage = state == ModelFile.State.DOWNLOADED
    return row


@pytest.fixture
def held_folder():
    holds = FinalFolderPresentationHolds()
    scans = LocalScanEvidence()
    remote = SystemFile(ROOT_NAME, 100, True)
    local = SystemFile(ROOT_NAME, 5, True)
    published = root(PAIR_ID, ModelFile.State.DOWNLOADED)
    move = MovePublicationScope(FENCE, BINDING)
    holds.record_completed(published.file_id, published, remote, local, move, scans)
    return holds, scans, remote, local, published


def same_move(file_id, pair_id):
    assert file_id == ModelFile.build_file_id(ROOT_NAME, PAIR_ID) and pair_id == PAIR_ID
    return BINDING


def test_exercised_hold_survives_root_observation_and_rebuilds_after_complete_pair(held_folder):
    holds, scans, remote, local, published = held_folder
    candidate = root(PAIR_ID)
    check = dict(scans=scans, current_binding=same_move, explicitly_stopped=False)
    assert holds.should_keep(published, candidate, published, remote, local, **check)

    scans.current_fence = None
    assert not holds.retire(scans, same_move)
    assert holds.should_keep(published, candidate, published, remote, local, **check)
    scans.completed_generation += 1
    assert holds.retire(scans, same_move)
    assert not holds
    assert not holds.retire(scans, same_move)


def test_only_the_committed_same_source_and_existing_terminal_row_can_be_held(held_folder):
    holds, scans, remote, local, published = held_folder
    candidate = root(PAIR_ID)
    check = dict(scans=scans, current_binding=same_move, explicitly_stopped=False)
    peer = root("peer")
    assert holds.selected_keys({peer.file_id, candidate.file_id}) == {(PAIR_ID, ROOT_NAME)}
    assert not holds.should_keep(published, peer, published, remote, local, **check)
    assert not holds.should_keep(published, candidate, None, remote, local, **check)
    assert not holds.should_keep(published, candidate, published, SystemFile(ROOT_NAME, 100, True), local, **check)
    assert not holds.should_keep(published, candidate, published, remote, SystemFile(ROOT_NAME, 5, True), **check)
    assert not holds.should_keep(published, candidate, published, remote, local, **(check | {"explicitly_stopped": True}))
    candidate.explicitly_stopped = True
    assert not holds.should_keep(published, candidate, published, remote, local, **check)
    scans.current_fence = None
    assert not holds.retire(scans, same_move)
    assert not holds


@pytest.mark.parametrize("revocation", ["layout", "lifecycle", "refresh_or_missing_marker", "session", "new_fence"])
def test_withheld_row_rebuilds_when_its_own_move_proof_is_revoked(held_folder, revocation):
    holds, scans, remote, local, published = held_folder
    candidate = root(PAIR_ID)
    assert holds.should_keep(published, candidate, published, remote, local,
                             scans=scans, current_binding=same_move, explicitly_stopped=False)
    binding = BINDING
    if revocation == "session":
        scans.session_token = "restarted"
    elif revocation == "new_fence":
        scans.current_fence = (PAIR_ID, ROOT_NAME, FENCE[2], FENCE[3] + 1)
    elif revocation == "layout":
        binding = (2, 8, "/other-final", "/stage")
    elif revocation == "lifecycle":
        binding = (3, 7, "/final", "/stage")
    else:
        binding = None
    assert holds.retire(scans, lambda _file_id, _pair_id: binding)
    assert not holds


def test_record_requires_an_already_published_terminal_root_and_current_move_fence():
    holds = FinalFolderPresentationHolds()
    scans = LocalScanEvidence()
    remote = SystemFile(ROOT_NAME, 100, True)
    local = SystemFile(ROOT_NAME, 5, True)
    incomplete = root(PAIR_ID)
    complete = root(PAIR_ID, ModelFile.State.DOWNLOADED)
    move = MovePublicationScope(FENCE, BINDING)
    holds.record_completed(incomplete.file_id, incomplete, remote, local, move, scans)
    assert not holds
    scans.current_fence = None
    holds.record_completed(complete.file_id, complete, remote, local, move, scans)
    assert not holds
