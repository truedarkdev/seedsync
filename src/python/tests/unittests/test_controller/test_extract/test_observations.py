from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

from controller.extract import ExtractCompletedResult, ExtractFailedResult, ExtractStatus, ExtractStatusResult
from controller.extract.observations import ExtractionBatch
from model import ModelFile


def test_only_the_newest_failure_in_the_matching_scope_suppresses_a_worker_row():
    at = datetime.now()
    rows = [ExtractStatus("archive", False, ExtractStatus.State.EXTRACTING, key, pair)
            for key, pair in [("retry", "a"), ("other", "a"), ("live", "b"), (None, None)]]
    failures = [
        ExtractFailedResult(at, "archive", False, "other", "a"),
        ExtractFailedResult(at - timedelta(seconds=1), "archive", False, "retry", "a"),
        ExtractFailedResult(at, "archive", False),
    ]
    batch = ExtractionBatch.observe(ExtractStatusResult(at, rows), [], failures)
    assert batch.statuses == [rows[0], rows[2]]
    assert batch.active(lambda pair: SimpleNamespace(name=pair.upper())) == [
        ("archive", "a", "A"), ("archive", "b", "B"),
    ]
    assert len(rows) == 4


def test_no_snapshot_preserves_status_and_removed_pairs_retire_without_adding_a_marker():
    at = datetime.now()
    valid = ExtractCompletedResult(at, "archive", False, path_pair_id="a")
    removed = ExtractCompletedResult(at, "archive", False, path_pair_id="b")
    failed = ExtractFailedResult(at, "broken", False)
    batch = ExtractionBatch.observe(None, [valid, removed], [failed])
    assert batch.statuses is None
    warn, markers = Mock(), set()
    assert batch.apply_results(markers, lambda pair: object() if pair == "a" else None, warn) == ([valid], [failed])
    assert markers == {ModelFile.build_file_id("archive", "a")}
    assert batch.terminal_ids() == markers | {ModelFile.build_file_id("archive", "b"), "broken"}
    warn.assert_called_once()
    assert ExtractionBatch.observe(ExtractStatusResult(at, []), [], []).statuses == []
