from concurrent.futures import ThreadPoolExecutor
from threading import Event, RLock
from types import SimpleNamespace
from unittest.mock import Mock

from controller import Controller
from controller.queue_retry import DeferredQueueIntent
from controller.scan import ScannerProcess
from controller.scan.queue_rescan import InitialScanHandoff, InitialScanWait, QueueScanBlocked, QueueScanEvidence, ScopedQueueScan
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


def _intent(file, *, joined=True):
    return DeferredQueueIntent(
        Controller.Command(Controller.Command.Action.QUEUE, file.file_id), file.file_id, file.path_pair_id,
        phase="initial_rescan", rescan_requested=True, rescan_generations=(("local", 3), ("remote", 6)),
        joined_rescan_tokens={"local": ("local", 4)} if joined else {},
    )


def test_reused_selected_proof_must_match_joined_receipt_on_each_turn():
    file, local, remote, scope = _handoff_fixture()
    proof = Mock(return_value=(SystemFile("folder", 0, True), "local", 4))

    def reserve():
        assert local.root_scan_admission_lock._is_owned() and remote.root_scan_admission_lock._is_owned()
        return True

    reservation = Mock(side_effect=reserve)
    intent = _intent(file)
    evidence = QueueScanEvidence(file, True, True, proof, fresh_root=lambda: True)
    assert scope.handoff(intent, evidence) == InitialScanHandoff(True, selected_root=True)
    proof.assert_called_once_with(file)
    reservation.assert_not_called()

    proof.return_value = SystemFile("folder", 0, True), "local", 5
    assert scope.handoff(intent, evidence, reserve=reservation).reason == "joined_local_root_unproven"
    assert proof.call_count == 2
    reservation.assert_not_called()

    proof.return_value = SystemFile("folder", 0, True), "local", 4
    assert scope.handoff(intent, evidence, reserve=reservation) == InitialScanHandoff(True, selected_root=True)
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
    with ThreadPoolExecutor(max_workers=1) as threads:
        held = threads.submit(hold_remote)
        try:
            assert entered.wait(1)
            result = scope.handoff(_intent(file), QueueScanEvidence(file, True, True, Mock()), reserve=reserve)
            assert result.reason == "remote_joined_scan_not_current"
            assert not local.root_scan_admission_lock._is_owned()
            reserve.assert_not_called()
        finally:
            release.set()
        held.result(timeout=1)


def test_pair_fallback_is_available_only_to_an_unjoined_initial_wait():
    file, _, remote, scope = _handoff_fixture()
    remote.generation = None  # The pair receipt is usable, but the live Remote process cannot prove selected-root authority.
    evidence = QueueScanEvidence(file, True, True, Mock(), fresh_root=lambda: True, absent_candidate=lambda: True)
    reserve = Mock()
    assert scope.handoff(_intent(file, joined=False), evidence, initial_timeout=120) == InitialScanHandoff(False, pair_fallback=True)
    assert scope.handoff(_intent(file, joined=False), evidence, initial_timeout=120, reserve=reserve).reason == (
        "joined_scan_reservation_unavailable"
    )
    blocked = scope.handoff(_intent(file), evidence, initial_timeout=120, reserve=reserve)
    assert isinstance(blocked, QueueScanBlocked) and blocked.reason == "remote_process_mismatch"
    reserve.assert_not_called()


def test_mismatched_selection_cannot_skip_scan_identity_or_read_a_root():
    file, _, _, scope = _handoff_fixture()
    other = ModelFile("same-pair-other-root", True)
    other.path_pair_id = file.path_pair_id
    fresh, reserve = Mock(return_value=True), Mock()
    blocked = scope.handoff(_intent(file), QueueScanEvidence(other, True, True, Mock(), fresh_root=fresh), reserve=reserve)
    assert blocked.reason == "joined_file_identity_unproven"
    fresh.assert_not_called()
    reserve.assert_not_called()


def test_soft_deadline_expires_when_missing_join_has_already_used_its_grace():
    file, _, _, authority = _handoff_fixture()
    scope = ScopedQueueScan(file.path_pair_id, authority.local, authority.remote, {})
    intent = _intent(file)
    intent.initial_scan_deadline.at = 0.0
    intent.initial_scan_deadline.grace_consumed = True
    result = scope.handoff(intent, QueueScanEvidence(file, True, True, Mock()), initial_timeout=120)
    assert result.wait is InitialScanWait.EXPIRED
    assert result.reason == "local_ack_missing"
