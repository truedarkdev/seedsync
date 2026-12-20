import ast
import inspect
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from controller.candidate_diff import CandidateDiff
from controller.candidate_publication import CandidatePublication, PublicationRetry
from controller.model_updater import ModelUpdater
from model import ModelFile


def test_update_entry_is_a_single_orchestration_layer():
    source = Path(inspect.getsourcefile(ModelUpdater)).read_text(encoding="utf-8")
    assert len(source.splitlines()) <= 2500
    updater = next(n for n in ast.parse(source).body if getattr(n, "name", "") == "ModelUpdater")
    entry = next(n for n in updater.body if getattr(n, "name", "") == "_update_once_impl")
    assert entry.end_lineno - entry.lineno + 1 <= 150
    assert not any(isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda))
                   for n in ast.walk(entry) if n is not entry)


def _candidate():
    return CandidatePublication(
        folders=None, model_builder=Mock(), choice=SimpleNamespace(pair=SimpleNamespace(build=None)),
        transfer=SimpleNamespace(progress=SimpleNamespace(replace=lambda operation, *, target: operation())),
        scan_wave=None, evidence=SimpleNamespace(local_pairs={"a"}, remote_pairs={"a"}),
        retry=PublicationRetry(None), diagnostics=None, new_model=Mock(), kind="full_build", observation=None,
    )


@pytest.mark.parametrize("recovery_fails", [False, True])
def test_failed_replacement_releases_only_its_reservation_and_preserves_original_error(recovery_fails):
    failed, peer = _candidate(), _candidate()
    if recovery_fails:
        failed.model_builder.request_rebuild.side_effect = ValueError("unavailable")
    row, cancel = object(), Mock()
    with pytest.raises(RuntimeError, match="publication"):
        failed.replace(Mock(side_effect=RuntimeError("publication")), reservation_file=row, cancel=cancel)
    failed.model_builder.request_rebuild.assert_called_once_with()
    cancel.assert_called_once_with(row)
    assert failed.retry.pending is not recovery_fails
    assert not peer.retry.pending
    failed.retry.complete()
    assert not failed.retry.pending


def test_candidate_mtime_requires_exact_selected_row_and_both_scan_receipts():
    candidate = _candidate()
    row = SimpleNamespace(path_pair_id="a")
    key = ModelFile.build_file_id("same", "a")
    candidate.new_model.get_file.return_value = row
    candidate.new_model._model_builder_candidate_local_source_origins = {key: "final"}
    candidate.new_model._model_builder_candidate_regular_final_mtimes = {key: 42}
    assert candidate.local_source(key, row) == ("final", 42)
    assert candidate.local_source(key, SimpleNamespace(path_pair_id="a")) == ("unknown", None)
    candidate.evidence.remote_pairs.clear()
    assert candidate.local_source(key, row) == ("final", None)
    candidate.choice.pair.build = SimpleNamespace(path_pair_id="a")
    assert candidate.allows(key)
    assert not candidate.allows(ModelFile.build_file_id("same", "b"))


def test_stale_reservations_release_individually_and_request_one_rebuild():
    moves = SimpleNamespace(candidate=_candidate(), attempts=Mock(), placements=SimpleNamespace(deferred=set()))
    diff = CandidateDiff(moves)
    left, right = SimpleNamespace(file_id="left"), SimpleNamespace(file_id="right")
    diff.stale(left, prepared=True)
    diff.stale(right, prepared=False)
    moves.attempts.cancel_pre_admission.assert_called_once_with(left)
    assert moves.placements.deferred == {"left", "right"}
    moves.candidate.model_builder.request_rebuild.assert_called_once_with()


def test_adoption_consumes_only_tokens_belonging_to_the_changed_row():
    candidate = _candidate()
    candidate.model_builder.invalidation_token_matches_file.side_effect = lambda token, key: (token, key) == (3, "a")
    candidate.record_applied_token(3, "b")
    candidate.record_applied_token(None, "a")
    candidate.record_applied_token(4, "a")
    assert candidate.applied_tokens == set()
    candidate.record_applied_token(3, "a")
    assert candidate.applied_tokens == {3}
