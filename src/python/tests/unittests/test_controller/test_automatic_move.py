from contextlib import closing

import pytest

from controller.automatic_move import AutomaticMoveAttempts, AutomaticMoveOutcome, MoveReservationDenial
from controller.retry_move import MoveFromStagingResult
from model import ModelFile


@pytest.fixture
def placements():
    selected, peer = ModelFile("sample.bin", False), ModelFile("sample.bin", False)
    selected.path_pair_id, peer.path_pair_id = "selected", "peer"
    current = {file.file_id: file for file in (selected, peer)}
    owners, changes, releases = {}, [], []

    def reserve(file_id):
        if file_id in owners:
            return None
        token = object()
        owners[file_id] = token
        return token

    def release(file_id, token):
        releases.append((file_id, token))
        if owners.get(file_id) is token:
            del owners[file_id]

    def publish(file, pending):
        changes.append((file.file_id, pending))
        current[file.file_id].final_move_pending = pending

    moves = AutomaticMoveAttempts(reserve, release, publish, current.__getitem__, lambda *_: False)
    with closing(moves):
        yield moves, selected, peer, owners, changes, releases, current


def test_pre_admission_becomes_one_live_reservation_and_never_advertises_moving_twice(placements):
    moves, file, peer, owners, changes, releases, _ = placements
    assert moves.pre_admit(file) is None
    assert moves.pre_admitted(file.file_id) and file.final_move_pending
    token = owners[file.file_id]

    with moves.running(file) as attempt:
        assert not moves.pre_admitted(file.file_id)
        assert owners[file.file_id] is token
        with moves.running(file) as blocked:
            assert blocked is MoveReservationDenial.OWNED
        with moves.running(peer) as independent:
            assert independent.finish(MoveFromStagingResult.COMPLETED, quiet=False) is AutomaticMoveOutcome.PLACED
        assert owners == {file.file_id: token}
        assert attempt.finish(MoveFromStagingResult.COMPLETED, quiet=False) is AutomaticMoveOutcome.PLACED

    assert [pending for file_id, pending in changes if file_id == file.file_id] == [False]
    assert releases[-1] == (file.file_id, token) and not owners


def test_cancel_before_publication_and_failed_execution_release_the_exact_token(placements):
    moves, file, peer, owners, changes, releases, _ = placements
    assert moves.pre_admit(file) is None
    prior = owners[file.file_id]
    moves.cancel_pre_admission(file)
    moves.cancel_pre_admission(file)
    assert releases == [(file.file_id, prior)]
    assert changes == [(file.file_id, False)]
    assert not file.final_move_pending
    assert moves.pre_admit(peer) is None
    peer_token = owners[peer.file_id]

    with pytest.raises(RuntimeError, match="copy failed"):
        with moves.running(file):
            token = owners[file.file_id]
            assert file.final_move_pending
            raise RuntimeError("copy failed")

    assert changes[-2:] == [(file.file_id, True), (file.file_id, False)]
    assert releases[-1] == (file.file_id, token)
    assert owners == {peer.file_id: peer_token}
    moves.close()
    assert not owners and releases[-1] == (peer.file_id, peer_token)


@pytest.mark.parametrize(("result", "covered", "stop", "retained", "outcome"), [
    (MoveFromStagingResult.DEFERRED, False, False, True, AutomaticMoveOutcome.DEFERRED),
    (MoveFromStagingResult.DEFERRED, True, True, False, AutomaticMoveOutcome.DEFERRED),
    (MoveFromStagingResult.FAILED, True, False, True, AutomaticMoveOutcome.RETRY),
    (MoveFromStagingResult.CONFLICT, False, False, False, AutomaticMoveOutcome.RETRY),
    (MoveFromStagingResult.FAILED, True, True, False, AutomaticMoveOutcome.RETRY),
    (MoveFromStagingResult.NO_MOVE_APPLICABLE, True, False, False, AutomaticMoveOutcome.SAME_PATH),
    (MoveFromStagingResult.ALREADY_COMPLETED, True, False, False, AutomaticMoveOutcome.COMPLETED),
])
def test_phase_settlement_uses_replacement_model_and_preserves_a_new_reservation(
        placements, result, covered, stop, retained, outcome,
):
    moves, file, _, owners, _, releases, current = placements
    with moves.running(file) as attempt:
        token = owners[file.file_id]
        replacement = ModelFile(file.name, False)
        replacement.path_pair_id = file.path_pair_id
        replacement.final_move_pending = True
        replacement.complete_local_coverage = covered
        replacement.explicitly_stopped = stop
        current[file.file_id] = replacement
        successor = owners[file.file_id] = object()
        assert attempt.finish(result, quiet=True) is outcome

    assert replacement.final_move_pending is retained
    assert replacement.explicitly_stopped is stop
    assert releases == [(file.file_id, token)]
    assert owners == {file.file_id: successor}


@pytest.mark.parametrize("quiet", [True, False])
def test_unrecognized_move_result_never_claims_completion(placements, quiet):
    moves, file, _, owners, *_ = placements
    with moves.running(file) as attempt:
        assert attempt.finish(object(), quiet=quiet) is AutomaticMoveOutcome.DEFERRED
    assert not owners and file.final_move_pending
