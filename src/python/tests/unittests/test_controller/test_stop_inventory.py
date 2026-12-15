import posixpath
from unittest.mock import patch

from controller.stop_settlement import StopCensus, StopSettlement
from lftp import LftpJobStatus
from model import ModelFile


def _row(relative, pair="a", kind=LftpJobStatus.Type.PGET):
    return (ModelFile.build_file_id(relative, pair), pair, f"/remote/{pair}/{relative}", f"/stage/{pair}/{relative}",
            kind, LftpJobStatus.State.RUNNING, None)


def _stop(relative, directory=False, pair="a"):
    return StopSettlement([], pair_id=pair, remote_path=f"/remote/{pair}/{relative}", is_dir=directory)


def test_stop_inventory_indexes_paths_once_for_all_waiters():
    roots = {"a": ("/remote/a", "/stage/a")}
    rows = tuple(_row(f"folder-{n}/leaf") for n in range(64))
    with patch("posixpath.commonpath", wraps=posixpath.commonpath) as comparisons:
        census = StopCensus.bind(rows, roots)
        assert census is not None
        for n in range(64):
            assert census.proves_absence(_stop(f"folder-{n}/peer"))
            assert not census.proves_absence(_stop(f"folder-{n}", directory=True))
        print('comparisons', comparisons.call_count)
        assert comparisons.call_count <= len(rows) * 2


def test_stop_inventory_matches_exact_files_and_overlapping_directories_only():
    roots = {pair: (f"/remote/{pair}", f"/stage/{pair}") for pair in ("a", "b")}
    rows = (_row("dir", kind=LftpJobStatus.Type.MIRROR), _row("peer/one"), _row("dir/two", "b"))
    census = StopCensus.bind(rows, roots)
    assert census is not None
    assert not census.proves_absence(_stop("dir"))
    assert not census.proves_absence(_stop("dir/three"))
    assert census.proves_absence(_stop("dir/three", pair="b"))
    assert census.proves_absence(_stop("directory", directory=True))
    assert census.proves_absence(_stop("peer"))
    assert not census.proves_absence(_stop("peer", directory=True))
    assert not census.proves_absence(_stop("dir", directory=True, pair="b"))
    assert StopCensus.bind(rows + rows[:1], roots) is None
    assert StopCensus.bind(rows, dict(roots, mixed=("/remote", "/stage"))) is None


def test_stop_observer_reuses_the_snapshot_and_checks_each_deadline_at_delivery():
    from concurrent.futures import Future
    from controller.lftp_operation_settlement import LftpOperation
    from controller.stop_settlement import StopObserver

    results = []
    calls = []

    def roots():
        calls.append(True)
        return {"a": ("/remote/a", "/stage/a")}

    ops = [LftpOperation("stop", Future(), stop=_stop(name)) for name in ("one", "two", "three", "four")]
    for op in ops:
        op.stop.begin_observing(4, 0)
    observer = StopObserver(lambda op: op is not ops[3], lambda op: results.append((op, "expired")),
                            lambda op, ok, *_: results.append((op, ok)))
    rows = (_row("peer"),)
    with patch("controller.stop_settlement.time.monotonic", return_value=2):
        observer.observe(ops, rows, False, 4, True, roots)
        observer.observe(ops[:3], rows, True, 3, True, roots)
    assert not calls and not results
    with patch("controller.stop_settlement.time.monotonic", side_effect=[2, 29, 30]):
        observer.observe(ops, rows, True, 4, True, roots)
    assert calls == [True]
    assert results == [(ops[0], True), (ops[1], True), (ops[2], "expired"), (ops[3], False)]


def test_child_resume_needs_unique_stage_ownership_and_preserves_legacy_lookup():
    from controller.child_resume import child_census_inventory

    status = LftpJobStatus(7, LftpJobStatus.Type.GET, LftpJobStatus.State.RUNNING, "payload", "",
                           remote_path="/remote/a/payload", local_path="/stage/a/payload")
    assert child_census_inventory([status], {None: ("/remote/a", "/stage/a")}) == {(None, "payload"): [status]}
    status.path_pair_id = "a"
    roots = {"a": ("/remote/a", "/stage/a"), "b": ("/remote/b", "/stage")}
    assert child_census_inventory([status], roots) is None
    roots["b"] = ("/remote/b", None)
    assert child_census_inventory([status], roots) is None
    roots["b"] = ("/remote/b", "/stage/b")
    assert child_census_inventory([status], roots) == {("a", "payload"): [status]}
