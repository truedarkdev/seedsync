from contextlib import closing

import pytest

from controller.automatic_move import AutomaticMoveAttempts, MoveReservationDenial
from controller.pending_completion_proof import CompletionRoute
from controller.placement_completion import DownloadCompletion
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
    assert moves.pre_admit(file, CompletionRoute.PEER) is None
    assert moves.pre_admitted_route(file) is CompletionRoute.PEER
    replacement = ModelFile(file.name, False)
    replacement.path_pair_id = file.path_pair_id
    assert replacement.file_id == file.file_id and moves.pre_admitted_route(replacement) is None
    assert moves.pre_admitted(file.file_id) and file.final_move_pending
    token = owners[file.file_id]

    def placement():
        assert not moves.pre_admitted(file.file_id)
        assert moves.pre_admitted_route(file) is None
        assert owners[file.file_id] is token
        with moves.execute(file, lambda: pytest.fail("overlapping placement ran"), count_as_attempt=True) as blocked:
            assert blocked is MoveReservationDenial.OWNED
        assert not moves.attempted(file.file_id)
        with moves.execute(peer, lambda: MoveFromStagingResult.COMPLETED, count_as_attempt=True) as peer_result:
            assert peer_result is MoveFromStagingResult.COMPLETED and moves.attempted(peer.file_id)
        assert owners == {file.file_id: token}
        return MoveFromStagingResult.COMPLETED

    with moves.execute(file, placement, count_as_attempt=True) as result:
        assert result is MoveFromStagingResult.COMPLETED and moves.attempted(file.file_id)
        assert owners == {file.file_id: token}

    assert [pending for file_id, pending in changes if file_id == file.file_id] == [False]
    assert releases[-1] == (file.file_id, token) and not owners


def test_cancel_before_publication_and_failed_execution_release_the_exact_token(placements):
    moves, file, peer, owners, changes, releases, _ = placements
    assert moves.pre_admit(file, CompletionRoute.ORDINARY) is None
    prior = owners[file.file_id]
    moves.cancel_pre_admission(file)
    moves.cancel_pre_admission(file)
    assert releases == [(file.file_id, prior)]
    assert changes == [(file.file_id, False)]
    assert not file.final_move_pending
    assert moves.pre_admit(peer, CompletionRoute.ORDINARY) is None
    peer_token = owners[peer.file_id]
    offered = []

    def copy_failure():
        offered.append(owners[file.file_id])
        assert file.final_move_pending
        raise RuntimeError("copy failed")

    with pytest.raises(RuntimeError, match="copy failed"):
        with moves.execute(file, copy_failure, count_as_attempt=True):
            pytest.fail("copy failure returned a result")

    assert changes[-2:] == [(file.file_id, True), (file.file_id, False)]
    assert releases[-1] == (file.file_id, offered[0]) and not moves.attempted(file.file_id)
    assert owners == {peer.file_id: peer_token}
    moves.close()
    assert not owners and releases[-1] == (peer.file_id, peer_token)


@pytest.mark.parametrize(("result", "covered", "stop", "retained"), [
    (MoveFromStagingResult.DEFERRED, False, False, True),
    (MoveFromStagingResult.DEFERRED, True, True, False),
    (MoveFromStagingResult.FAILED, True, False, True),
    (MoveFromStagingResult.CONFLICT, False, False, False),
    (MoveFromStagingResult.FAILED, True, True, False),
    (MoveFromStagingResult.NO_MOVE_APPLICABLE, True, False, False),
    (MoveFromStagingResult.ALREADY_COMPLETED, True, False, False),
])
def test_phase_settlement_uses_replacement_model_and_preserves_a_new_reservation(
        placements, result, covered, stop, retained,
):
    moves, file, _, owners, _, releases, current = placements
    with moves.execute(file, lambda: result, count_as_attempt=False) as receipt:
        token = owners[file.file_id]
        replacement = ModelFile(file.name, False)
        replacement.path_pair_id = file.path_pair_id
        replacement.final_move_pending = True
        replacement.complete_local_coverage = covered
        replacement.explicitly_stopped = stop
        current[file.file_id] = replacement
        successor = owners[file.file_id] = object()
        assert receipt is result

    assert replacement.final_move_pending is retained
    assert replacement.explicitly_stopped is stop
    assert releases == [(file.file_id, token)]
    assert owners == {file.file_id: successor}
    assert not moves.attempted(file.file_id)


@pytest.mark.parametrize("count_as_attempt", [True, False])
def test_unrecognized_move_result_never_claims_completion(placements, count_as_attempt):
    moves, file, _, owners, *_ = placements
    with moves.execute(file, object, count_as_attempt=count_as_attempt) as result:
        assert result is MoveFromStagingResult.DEFERRED
    assert not owners and file.final_move_pending
    assert moves.attempted(file.file_id) is count_as_attempt


@pytest.mark.parametrize("result", [None, MoveFromStagingResult.COMPLETED, MoveFromStagingResult.DEFERRED])
def test_settlement_error_releases_its_token_after_the_actual_result(placements, result):
    moves, file, _, owners, _, releases, _ = placements
    with pytest.raises(ValueError, match="settlement failed"):
        with moves.execute(file, lambda: result, count_as_attempt=True) as receipt:
            token = owners[file.file_id]
            assert receipt is result and file.final_move_pending
            raise ValueError("settlement failed")
    assert releases == [(file.file_id, token)] and not owners
    assert file.final_move_pending is (result is MoveFromStagingResult.DEFERRED)
    assert moves.attempted(file.file_id) is (result is not None)


@pytest.mark.parametrize(("recovering", "settled", "expected"), [
    (False, None, DownloadCompletion.LOCAL),
    (True, None, None),
    (True, False, DownloadCompletion.LOCAL),
    (True, True, DownloadCompletion.PLACED),
])
def test_existing_final_uses_exact_candidate_and_journal_proof(placements, recovering, settled, expected):
    moves, file, _, owners, *_ = placements
    file.state = ModelFile.State.DOWNLOADED
    file.remote_size = file.local_size = 12
    file.complete_local_coverage = True
    seen = []

    def origin(file_id, candidate):
        assert file_id == file.file_id and candidate is file
        return "final", 100

    def journal(*scope):
        seen.append(scope)
        return settled

    result = moves.existing_final(file, origin, journal, retirement_known=True, recovering=recovering)
    assert result is expected and not moves.attempted(file.file_id) and not owners
    assert seen == ([(file.name, file.path_pair_id, 12, 100)] if recovering else [])

    assert moves.existing_final(file, lambda *_: pytest.fail("unknown journal inventory"), journal,
                                retirement_known=False, recovering=recovering) is None
    assert moves.pre_admit(file, CompletionRoute.ORDINARY) is None
    assert moves.existing_final(file, lambda *_: pytest.fail("reserved placement was bypassed"), journal,
                                retirement_known=True, recovering=recovering) is None
