from contextlib import closing
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from controller.automatic_move import AutomaticMoveAttempts, AutomaticMoveMarkers
from controller.completion_history import CompletionHistory, completed_scopes
from controller.controller_persist import ControllerPersist
from controller.pending_completion import PendingCompletions
from controller.pending_completion_proof import CompletionRoute
from controller.placement_cycle import PlacementCycle
from controller.root_move_retries import RootMoveRetries
from controller.scan.final_visibility import FinalMoveVisibility
from model import Model, ModelDiff, ModelFile


@pytest.fixture
def placement():
    model = Model()
    file = ModelFile("sample", False)
    file.path_pair_id = "one"
    file.state = ModelFile.State.DOWNLOADED
    model.add_file(file)
    markers = AutomaticMoveMarkers(ControllerPersist(), RootMoveRetries(), PendingCompletions(),
                                   FinalMoveVisibility(), 3, (1, 2))
    reserve, release = Mock(), Mock()
    attempts = AutomaticMoveAttempts(reserve, release, Mock(), model.get_file, lambda *_: False, set())
    with closing(attempts):
        yield PlacementCycle(model, markers, attempts, set(), lambda _: True,
                             lambda _: True, lambda *_: False), file, reserve, release


def test_recheck_budget_after_prepublication_reservation(placement):
    cycle, file, reserve, release = placement
    cycle.markers.pending.add((file.name, file.path_pair_id, None))
    reason = cycle.before_publication(ModelDiff.Change.ADDED, file, origin=lambda *_: ("stage", None),
                                      route=lambda _: CompletionRoute.REGULAR)
    assert reason is None
    reserve.assert_called_once_with(file.file_id)
    cycle.markers.persist.move_failure_counts[file.file_id] = 3
    assert cycle.after_publication(file).failure_limit_reached
    release.assert_called_once_with(file.file_id, reserve.return_value)
    assert not cycle.attempts.pre_admitted(file.file_id)


def test_quiet_restart_requires_current_authority_and_honors_stop(placement):
    cycle, file, reserve, _ = placement
    cycle.markers.persist.move_failure_counts[file.file_id] = 1
    cycle.restore()
    route, decision = Mock(return_value=None), Mock()
    def retry():
        return list(cycle.pending_moves(route=route, decision=decision, discard=cycle.markers.pending.discard))
    assert retry() == []
    assert file.file_id in cycle.markers.pending
    route.return_value = CompletionRoute.REGULAR
    assert retry() == [(file, CompletionRoute.REGULAR)]
    cycle.stopped = lambda *_: True
    assert retry() == []
    assert file.file_id not in cycle.markers.pending
    assert route.call_count == 2
    reserve.assert_not_called()


def test_peer_retry_requires_rebuild_without_taking_ownership(placement):
    cycle, file, reserve, _ = placement
    cycle.markers.persist.move_failure_counts[file.file_id] = 1
    cycle.selected = lambda _: False
    cycle.restore()
    assert cycle.rebuild_reason
    assert not cycle.markers.pending
    reserve.assert_not_called()


def test_one_history_pass_preserves_incomplete_pair_and_pending(placement):
    cycle, file, _, _ = placement
    markers, builder = cycle.markers, Mock()
    persist = markers.persist
    stale = ModelFile.build_file_id("gone", "one")
    peer = ModelFile.build_file_id("gone", "two")
    pending = ModelFile.build_file_id("quiet", "one")
    markers.pending.add(("quiet", "one", None))
    keys = {file.file_id, stale, peer, pending}
    persist.downloaded_file_names.update(keys)
    persist.downloaded_timestamps.update(dict.fromkeys(keys, 1))
    persist.final_move_succeeded_file_names.update(keys)
    persist.move_failure_counts.update(dict.fromkeys(keys, 1))
    persist.extracted_file_names.update(keys)
    markers.retries.deferred.update(keys)
    pairs = completed_scopes({"one", "two"}, SimpleNamespace(is_progress=True, completed_path_pair_ids={"one"}), None)
    history = CompletionHistory.reconcile(cycle.model, markers, pairs)
    history.apply(markers, builder)
    for remaining in (persist.downloaded_file_names, persist.downloaded_timestamps, persist.final_move_succeeded_file_names,
                      persist.move_failure_counts, persist.extracted_file_names, markers.retries.deferred):
        assert set(remaining) == keys - {stale}
    builder.set_downloaded_timestamps.assert_called_once()
    builder.set_move_failed_files.assert_called_once()
    builder.set_extracted_files.assert_called_once()
