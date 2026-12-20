from datetime import datetime
from unittest.mock import patch

from controller.scan.progressive import _ProgressiveScanAccumulator
from controller.scan.publication import ScanPublicationInput
from controller.scan.reconciliation import JointScanReconciler, ScanSideState, reconcile_scan_publication
from controller.scan.scanner_process import ScannerResult
from system import SystemFile


_PAIRS = {"selected", "peer"}


def _observe(accumulator, session, generation, sizes, *, final=True):
    files = []
    for pair_id, size in sizes.items():
        if size is not None:
            file = SystemFile("file.bin", size)
            file.path_pair_id = pair_id
            files.append(file)
    pairs = set(sizes)
    result = accumulator.apply([ScannerResult(
        datetime.now(), files, scanned_path_pair_ids=pairs, completed_path_pair_ids=pairs if final else set(),
        generation=generation, session_token=session, is_progress=True, is_scan_final=final,
        is_full_snapshot=final, full_snapshot_path_pair_ids=pairs if final else set(),
        is_targeted_scan=len(pairs) == 1,
    )], _PAIRS)
    return ScanPublicationInput.observe(result, accumulator, progressive=True)


def _reconcile(owner, local, remote, *, authoritative=True):
    return reconcile_scan_publication(
        owner, local, remote, _PAIRS, "", authoritative=authoritative, first_published=authoritative, pair_delta=True,
    )


def test_required_final_uses_one_pass_and_retains_unselected_roots():
    local, remote = _ProgressiveScanAccumulator(), _ProgressiveScanAccumulator()
    owner = JointScanReconciler()
    baseline = _reconcile(
        owner, _observe(local, "local", 1, {"selected": 7, "peer": 11}),
        _observe(remote, "remote", 1, {"selected": 7, "peer": 30}), authoritative=False,
    )
    peer_local = next(file for file in baseline.local_files if file.path_pair_id == "peer")
    peer_remote = next(file for file in baseline.remote_files if file.path_pair_id == "peer")
    with patch.object(owner, "reconcile", wraps=owner.reconcile) as roots:
        deletion = _reconcile(
            owner, _observe(local, "local", 2, {"selected": None}),
            _observe(remote, "remote", 2, {"selected": None}),
        )
        roots.assert_called_once()
        assert deletion.plan.final and deletion.plan.allowed
        assert deletion.selected_pairs == {"selected"}
        assert not deletion.local_files and not deletion.remote_files

        idle = _reconcile(owner, ScanPublicationInput.observe(None, local, progressive=True),
                          ScanPublicationInput.observe(None, remote, progressive=True))
        assert not idle.plan.allowed and idle.local is None
        roots.assert_called_once()

        retained_local, retained_remote, unknown = owner.reconcile(
            ScanSideState.observe(ScanPublicationInput.observe(None, local, progressive=True), None),
            ScanSideState.observe(ScanPublicationInput.observe(None, remote, progressive=True), None), _PAIRS,
        )
    assert not unknown
    assert len(retained_local) == len(retained_remote) == 1
    assert retained_local[0] is peer_local and retained_remote[0] is peer_remote


def test_unjoined_remote_final_keeps_peer_progress_in_the_partial_scope():
    local, remote = _ProgressiveScanAccumulator(), _ProgressiveScanAccumulator()
    owner = JointScanReconciler()
    _reconcile(owner, _observe(local, "local", 1, {"selected": 7, "peer": 11}),
               _observe(remote, "remote", 1, {"selected": 7, "peer": 30}), authoritative=False)

    wave = _reconcile(owner, _observe(local, "local", 2, {"peer": 19}, final=False),
                      _observe(remote, "remote", 2, {"selected": 7}))

    assert wave.selected_pairs is None and wave.plan.partial and not wave.plan.final
    assert wave.unknown == {"peer"}
    assert [(file.path_pair_id, file.size) for file in wave.local_files] == [("peer", 19)]
    assert [(file.path_pair_id, file.size) for file in wave.remote_files] == [("peer", 30)]
    assert wave.disjoint_local_presence({"selected"}) == {("peer", "file.bin")}
    assert not wave.disjoint_local_presence(_PAIRS)


def test_quiet_incomplete_pair_retains_uncertainty_without_replaying_the_library():
    from controller.scan.reconciliation import ReconciliationIntake

    local, remote = _ProgressiveScanAccumulator(), _ProgressiveScanAccumulator()
    owner = JointScanReconciler()
    _reconcile(owner, _observe(local, "local", 1, {"selected": 7, "peer": 11}),
               _observe(remote, "remote", 1, {"selected": 7, "peer": 11}), authoritative=False)
    partial = _observe(remote, "remote", 2, {"peer": 19}, final=False)
    left = ScanPublicationInput.observe(None, local, progressive=True)
    _reconcile(owner, left, partial, authoritative=False)
    assert remote.incomplete_pairs() == {"peer"}
    standing = owner.snapshot("peer")
    idle = ReconciliationIntake(left, ScanPublicationInput.observe(None, remote, progressive=True),
                                owner, authoritative=False, first_published=True)
    with patch.object(local, "snapshot_for_pairs", side_effect=AssertionError("local replay")), \
            patch.object(remote, "authority_for_pairs", side_effect=AssertionError("remote replay")), \
            patch.object(owner, "reconcile", side_effect=AssertionError("unexpected publication")), \
            patch("controller.scan.reconciliation.filter_remote_roots") as filtering:
        result = idle.reconcile(_PAIRS, lambda: "*.tmp", pair_delta=True)
        filtering.assert_not_called()
    assert not result.plan.final and not result.plan.allowed and not result.plan.partial
    assert result.unknown == {"peer"} and result.remote_incomplete == {"peer"}
    assert result.local is None and result.remote is None
    assert owner.snapshot("peer") == standing

    changed = _reconcile(owner, left, _observe(remote, "remote", 2, {"peer": 19}), authoritative=False)
    assert changed.plan.final and changed.plan.allowed and not changed.unknown
    assert next(item for item in changed.remote_files if item.path_pair_id == "peer").size == 19
