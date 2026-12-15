from contextlib import closing

import pytest

from controller.automatic_move import AutomaticMoveAttempts, AutomaticMoveMarkers, AutomaticMoveOutcome, MoveExecution, MoveReservationDenial
from controller.controller_persist import ControllerPersist
from controller.pending_completion import PendingCompletions
from controller.pending_completion_proof import CompletionRoute
from controller.retry_move import MoveFromStagingResult
from controller.root_move_retries import RootMoveRetries
from controller.scan.final_visibility import FinalMoveVisibility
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

    moves = AutomaticMoveAttempts(reserve, release, publish, current.__getitem__, lambda *_: False, set())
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
        with moves.execute(file, lambda: pytest.fail("overlapping placement ran"), quiet=False) as blocked:
            assert blocked is MoveReservationDenial.OWNED
        assert not moves.attempted(file.file_id)
        with moves.execute(peer, lambda: MoveExecution(MoveFromStagingResult.COMPLETED), quiet=False) as peer_result:
            assert peer_result is AutomaticMoveOutcome.PUBLISHED_FINAL and moves.attempted(peer.file_id)
        assert owners == {file.file_id: token}
        return MoveExecution(MoveFromStagingResult.COMPLETED)

    with moves.execute(file, placement, quiet=False) as result:
        assert result is AutomaticMoveOutcome.PUBLISHED_FINAL and moves.attempted(file.file_id)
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
        with moves.execute(file, copy_failure, quiet=False):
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
    with moves.execute(file, lambda: MoveExecution(result), quiet=True) as receipt:
        token = owners[file.file_id]
        replacement = ModelFile(file.name, False)
        replacement.path_pair_id = file.path_pair_id
        replacement.final_move_pending = True
        replacement.complete_local_coverage = covered
        replacement.explicitly_stopped = stop
        current[file.file_id] = replacement
        successor = owners[file.file_id] = object()
        assert receipt is AutomaticMoveOutcome.resolve(result, prior_final=False, quiet=True)

    assert replacement.final_move_pending is retained
    assert replacement.explicitly_stopped is stop
    assert releases == [(file.file_id, token)]
    assert owners == {file.file_id: successor}
    assert not moves.attempted(file.file_id)


@pytest.mark.parametrize("count_as_attempt", [True, False])
def test_unrecognized_move_result_never_claims_completion(placements, count_as_attempt):
    moves, file, _, owners, *_ = placements
    with moves.execute(file, lambda: MoveExecution(object()), quiet=not count_as_attempt) as result:
        assert result is AutomaticMoveOutcome.DEFER
    assert not owners and file.final_move_pending
    assert moves.attempted(file.file_id) is count_as_attempt


@pytest.mark.parametrize("result", [None, MoveFromStagingResult.COMPLETED, MoveFromStagingResult.DEFERRED])
def test_settlement_error_releases_its_token_after_the_actual_result(placements, result):
    moves, file, _, owners, _, releases, _ = placements
    with pytest.raises(ValueError, match="settlement failed"):
        with moves.execute(file, lambda: MoveExecution(result), quiet=False) as receipt:
            token = owners[file.file_id]
            assert receipt is (AutomaticMoveOutcome.resolve(result, prior_final=False, quiet=False) if result is not None else None)
            assert file.final_move_pending
            raise ValueError("settlement failed")
    assert releases == [(file.file_id, token)] and not owners
    assert file.final_move_pending is (result is MoveFromStagingResult.DEFERRED)
    assert moves.attempted(file.file_id) is (result is not None)


@pytest.mark.parametrize(("recovering", "settled", "expected"), [
    (False, None, AutomaticMoveOutcome.LOCAL),
    (True, None, None),
    (True, False, AutomaticMoveOutcome.LOCAL),
    (True, True, AutomaticMoveOutcome.EXISTING_FINAL),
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


@pytest.mark.parametrize("result", [None, MoveFromStagingResult.COMPLETED, MoveFromStagingResult.DEFERRED, MoveFromStagingResult.FAILED])
def test_superseded_execution_releases_only_its_reservation(placements, result):
    moves, file, _, owners, changes, releases, current = placements
    successor = object()
    offered = []

    def placement():
        offered.append(owners[file.file_id])
        replacement = ModelFile(file.name, False)
        replacement.path_pair_id = file.path_pair_id
        replacement.final_move_pending = True
        replacement.explicitly_stopped = result is MoveFromStagingResult.COMPLETED
        current[file.file_id] = replacement
        owners[file.file_id] = successor
        return MoveExecution(result, lifecycle_current=False)

    with moves.execute(file, placement, quiet=False) as receipt:
        assert receipt is None

    assert current[file.file_id].final_move_pending
    assert changes == [(file.file_id, True)]
    assert releases == [(file.file_id, offered[0])]
    assert owners == {file.file_id: successor}


@pytest.mark.parametrize(("result", "prior_final", "quiet", "expected"), [
    (MoveFromStagingResult.COMPLETED, False, False, AutomaticMoveOutcome.PUBLISHED_FINAL),
    (MoveFromStagingResult.ALREADY_COMPLETED, True, False, AutomaticMoveOutcome.EXISTING_FINAL),
    (MoveFromStagingResult.ALREADY_COMPLETED, False, False, AutomaticMoveOutcome.LOCAL),
    (MoveFromStagingResult.NO_MOVE_APPLICABLE, True, True, AutomaticMoveOutcome.SHARED_PATH),
    (MoveFromStagingResult.NO_MOVE_APPLICABLE, True, False, AutomaticMoveOutcome.EXISTING_FINAL),
    (MoveFromStagingResult.DEFERRED, True, True, AutomaticMoveOutcome.DEFER),
    (MoveFromStagingResult.FAILED, False, True, AutomaticMoveOutcome.RETRY),
    (MoveFromStagingResult.CONFLICT, False, False, AutomaticMoveOutcome.RETRY),
])
def test_automatic_move_outcome_distinguishes_publication_from_prior_markers(result, prior_final, quiet, expected):
    assert AutomaticMoveOutcome.resolve(result, prior_final=prior_final, quiet=quiet) is expected


def test_automatic_markers_request_one_deferred_scan_and_durable_retry_budget():
    persist, pending, retries, visibility = ControllerPersist(), PendingCompletions(), RootMoveRetries(), FinalMoveVisibility()
    markers = AutomaticMoveMarkers(persist, retries, pending, visibility, 2, (1, 2))
    file_id, entry = "sample", ("sample", None, None)
    persist.final_move_succeeded_file_names.add(file_id)
    visibility.published.add(file_id)
    assert markers.retain(file_id, entry, AutomaticMoveOutcome.DEFER)
    assert not markers.retain(file_id, entry, AutomaticMoveOutcome.DEFER)
    assert file_id in pending and not visibility.published
    assert not persist.move_failure_counts and not persist.final_move_succeeded_file_names

    assert markers.retain(file_id, entry, AutomaticMoveOutcome.RETRY)
    assert persist.move_failure_counts == {file_id: 1}
    assert not markers.failed_files() and file_id in retries.due
    assert markers.retain(file_id, entry, AutomaticMoveOutcome.RETRY)
    assert markers.failed_files() == {file_id} and file_id not in retries.due

    assert not markers.clear_retry(file_id)
    assert not persist.move_failure_counts
    assert markers.complete(file_id, AutomaticMoveOutcome.PUBLISHED_FINAL)
    assert not markers.complete(file_id, AutomaticMoveOutcome.PUBLISHED_FINAL)
    assert persist.downloaded_file_names == persist.final_move_succeeded_file_names == {file_id}

    markers.park_collision(file_id, entry)
    assert markers.failed_files() == {file_id}
    assert not persist.final_move_succeeded_file_names and not retries.due and not retries.deferred
