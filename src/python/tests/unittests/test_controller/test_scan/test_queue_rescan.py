from concurrent.futures import ThreadPoolExecutor
from threading import Event, RLock
from types import SimpleNamespace
from unittest.mock import Mock

from controller.scan import ScannerProcess
from controller.scan.queue_rescan import QueueScanReady, ScopedQueueScan
from model import ModelFile
from system import SystemFile


def _scanner(session, generation):
    scanner = Mock(spec=ScannerProcess)
    scanner.session_token, scanner.generation = session, generation
    scanner.root_scan_authority_snapshot.return_value = (session, generation, generation - 1)
    scanner.root_scan_admission_lock = RLock()
    return scanner


def test_join_subtracts_only_its_baseline_and_prioritizes_other_side():
    local, remote = _scanner("local", 4), _scanner("remote", 6)
    local.current_targeted_scan_token.return_value = ("local", 4)
    remote.current_targeted_scan_token.return_value = None
    scope = ScopedQueueScan("selected", local, remote, {"remote": {"selected": ("remote", 9), "peer": ("remote", 20)}})
    plan = scope.plan(join=True)
    assert plan.baselines == (("local", 3), ("remote", 9))
    assert plan.joined == {"local": ("local", 4)}
    scope.request(plan)
    local.prioritize_scan.assert_not_called()
    remote.prioritize_scan.assert_called_once_with("selected", require_successor=True)


def test_legacy_forces_both_scans_with_their_existing_signature():
    local = SimpleNamespace(root_scan_authority_snapshot=Mock(return_value=("local", 4, 3)), force_scan=Mock())
    remote = SimpleNamespace(session_token="remote", generation=6, force_scan=Mock())
    scope = ScopedQueueScan(None, local, remote, {})
    plan = scope.plan(join=True)
    assert plan.baselines == (("local", 4), ("remote", 6))
    assert not plan.joined
    scope.request(plan)
    local.force_scan.assert_called_once_with(None)
    remote.force_scan.assert_called_once_with(None)


def _handoff_fixture():
    pair = "selected"
    file = ModelFile("folder", True)
    file.path_pair_id, file.local_present = pair, True
    local, remote = _scanner("local", 5), _scanner("remote", 7)
    scope = ScopedQueueScan(pair, local, remote, {"local": {pair: ("local", 4)}, "remote": {pair: ("remote", 7)}})
    return file, local, remote, scope


def test_reused_selected_proof_must_match_joined_receipt_on_each_turn():
    file, local, remote, scope = _handoff_fixture()
    proof = Mock(return_value=(SystemFile("folder", 0, True), "local", 4))

    def reserve():
        assert local.root_scan_admission_lock._is_owned() and remote.root_scan_admission_lock._is_owned()

    reservation = Mock(side_effect=reserve)
    diagnostic = {}
    kwargs = dict(requested=True, baselines=(("local", 3), ("remote", 6)), joined={"local"},
                  fresh_root=lambda selected: (selected, True), current_root=proof,
                  pair_reconciled=lambda _: True, remote_reconciled={file.path_pair_id}, diagnostic=diagnostic)
    assert scope.handoff(file.file_id, file, **kwargs) is QueueScanReady.SELECTED_ROOT
    proof.assert_called_once_with(file)
    reservation.assert_not_called()

    proof.return_value = SystemFile("folder", 0, True), "local", 5
    assert scope.handoff(file.file_id, file, reserve=reservation, **kwargs) is None
    assert diagnostic["reason"] == "joined_local_root_unproven"
    assert proof.call_count == 2
    reservation.assert_not_called()

    proof.return_value = SystemFile("folder", 0, True), "local", 4
    assert scope.handoff(file.file_id, file, reserve=reservation, **kwargs) is QueueScanReady.SELECTED_ROOT
    reservation.assert_called_once()
    assert proof.call_count == 3


def test_busy_remote_fence_releases_local_without_reserving():
    file, local, remote, scope = _handoff_fixture()
    entered, release = Event(), Event()

    def hold_remote():
        with remote.root_scan_admission_lock:
            entered.set()
            assert release.wait(5)

    reserve = Mock()
    diagnostic = {}
    with ThreadPoolExecutor(max_workers=1) as threads:
        held = threads.submit(hold_remote)
        try:
            assert entered.wait(1)
            assert scope.handoff(
                file.file_id, file, requested=True, baselines=(("local", 3), ("remote", 6)), joined={"local"},
                fresh_root=None, current_root=Mock(), pair_reconciled=lambda _: True, remote_reconciled={file.path_pair_id},
                reserve=reserve, diagnostic=diagnostic,
            ) is None
            assert diagnostic["reason"] == "remote_joined_scan_not_current"
            assert not local.root_scan_admission_lock._is_owned()
            reserve.assert_not_called()
        finally:
            release.set()
        held.result(timeout=1)
