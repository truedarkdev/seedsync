"""Placement authority is independent of transport, presentation and diagnostics."""

from dataclasses import replace
from unittest.mock import Mock

import pytest

from controller import Controller, ControllerPersist, private_observation
from controller.placement_completion import PlacementOperation, PlacementOutcome
from tests.unittests.test_controller.test_private_copy_controller_isolation import _fixture_controller


Result = Controller.MoveFromStagingResult


@pytest.mark.parametrize("fact,expected", [
    (Result.FAILED, PlacementOutcome.RETRY),
    (Result.CONFLICT, PlacementOutcome.RETRY),
    (Result.DEFERRED, PlacementOutcome.DEFER),
    (Result.COMPLETED, PlacementOutcome.PUBLISHED_FINAL),
    (Result.ALREADY_COMPLETED, PlacementOutcome.LOCAL),
    (Result.NO_MOVE_APPLICABLE, PlacementOutcome.SHARED_PATH),
    (100, PlacementOutcome.DEFER),
    (True, PlacementOutcome.DEFER),
])
def test_one_decision_with_no_inferred_publication(fact, expected):
    persist = ControllerPersist()
    persist.display_progress_floors["leaf"] = 100
    operation = PlacementOperation(persist, "leaf")
    outcome = PlacementOutcome.resolve(fact, prior_final=False, quiet=True)
    assert outcome is expected
    if outcome.pending:
        with pytest.raises(ValueError):
            operation.complete(outcome)
        assert not persist.downloaded_file_names
    else:
        assert operation.complete(outcome)
        assert not operation.complete(outcome)
    assert ("leaf" in persist.final_move_succeeded_file_names) is (fact is Result.COMPLETED)


@pytest.mark.parametrize("failure", ["disabled", "enabled", "start", "observe_paths", "finish", "archive", "trace"])
@pytest.mark.parametrize("collision", [True, False])
def test_stage_observers_cannot_decide_custody(tmp_path, monkeypatch, failure, collision):
    controller = _fixture_controller(tmp_path)
    stage, final = tmp_path / "stage", tmp_path / "final"
    stage.mkdir()
    final.mkdir()
    src, dst = stage / "item", final / "item"
    src.write_bytes(b"selected")
    if collision:
        dst.write_bytes(b"different")
    observer = Mock()
    start = Mock(return_value=None if failure == "disabled" else observer)
    monkeypatch.setattr(private_observation.ScopedMoveObservation, "start", start)
    execution = controller.stage_execution
    reports = replace(execution.reports, archive=Mock(return_value=None), trace=Mock(return_value=None))
    execution = replace(execution, reports=reports)
    if failure == "start":
        start.side_effect = RuntimeError()
    elif failure in ("observe_paths", "finish"):
        getattr(observer, failure).side_effect = RuntimeError()
    elif failure in ("trace", "archive"):
        getattr(reports, failure).side_effect = RuntimeError()
    result = execution.move("item", anchored_paths=tuple(map(str, (stage, final, src, dst))))
    assert result is (Result.CONFLICT if collision else Result.COMPLETED)
    assert dst.read_bytes() == (b"different" if collision else b"selected")
    if collision:
        assert src.read_bytes() == b"selected"
    else:
        assert not src.exists()
    if failure == "enabled":
        observer.observe_paths.assert_called_once_with(str(src), str(dst))
        observer.finish.assert_called_once_with(result)
