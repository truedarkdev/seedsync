"""Pair and session boundaries of the progressive scan evidence owner."""

from datetime import datetime

from controller.scan.progressive import _ProgressiveScanAccumulator
from controller.scan.scanner_process import ScannerResult
from system import SystemFile


def _root(pair, size):
    root = SystemFile("shared-root", size)
    root.path_pair_id = pair
    return root


def _event(pair, generation, roots, *, session="current", complete=False,
           failed=False, markers=None):
    return ScannerResult(
        datetime.now(), roots, scanned_path_pair_ids={pair}, generation=generation,
        session_token=session, is_progress=True, failed=failed,
        root_names={"shared-root"}, is_scan_final=complete or failed,
        completed_path_pair_ids={pair} if complete else set(),
        is_full_snapshot=complete,
        full_snapshot_path_pair_ids={pair} if complete else set(),
        unchanged_root_fingerprints_by_pair={pair: markers} if markers else {},
    )


def test_published_inventory_uses_the_same_pair_and_failure_boundaries_as_snapshot():
    evidence = _ProgressiveScanAccumulator()
    a = _root("pair-a", 7)
    b = _root("pair-b", 11)
    updating_a = _root("pair-a", 13)

    evidence.apply([
        _event("pair-a", 1, [a], complete=True),
        _event("pair-b", 1, [b], complete=True),
    ])
    progress = evidence.apply([_event("pair-a", 2, [updating_a])])
    assert progress.files == list(evidence.snapshot().values())
    assert evidence.snapshot() == {("pair-a", a.name): updating_a, ("pair-b", b.name): b}
    assert evidence.authority() == evidence.snapshot()

    failed = evidence.apply([_event("pair-a", 2, [], failed=True)])
    assert failed.failed
    assert failed.files == list(evidence.snapshot().values())
    assert evidence.snapshot() == {("pair-a", a.name): a, ("pair-b", b.name): b}
    assert evidence.incomplete_pairs() == {"pair-a"}

    evidence.set_session_token("replacement")
    assert evidence.apply([_event("pair-b", 3, [b], complete=True)]) is None
    assert evidence.snapshot() == evidence.authority() == {}


def test_marker_diagnostic_and_admission_use_the_same_committed_pair_proof():
    evidence = _ProgressiveScanAccumulator()
    a = _root("pair-a", 7)
    b = _root("pair-b", 11)
    evidence.apply([
        _event("pair-a", 1, [a], complete=True),
        _event("pair-b", 1, [b], complete=True),
    ])
    digest = evidence.accepted_root_fingerprints()["pair-a"]["shared-root"]

    progress = evidence.apply([
        _event("pair-a", 2, [], complete=True, markers={"shared-root": digest}),
        _event("pair-b", 2, [], complete=True, markers={"shared-root": digest}),
    ], scan_marker_trace_enabled=True)

    assert progress.completed_path_pair_ids == {"pair-a"}
    assert progress.unknown_path_pair_ids == {"pair-b"}
    assert evidence.snapshot() == {("pair-a", a.name): a, ("pair-b", b.name): b}
    assert evidence.accepted_root_fingerprints() == {"pair-a": {a.name: digest}}
    assert [
        (row["marker_count"], row["mismatch_count"]) for row in evidence.scan_marker_trace()
    ] == [(1, 0), (1, 1)]
