"""A finished Queue still needs a current scan and a complete status poll."""

import os
from datetime import datetime
from unittest.mock import Mock

import pytest

from controller.lftp_operation_settlement import LftpCompletion
from controller.lftp_status_intake import LftpStatusIntake, LftpStatusObservation
from controller.model_builder import ModelBuilder
from controller.pending_completion import PendingCompletions
from controller.pending_regular import RegularAuthority
from controller.placement_completion import MoveBinding
from controller.queue_admission import LftpQueueResult
from controller.queue_dispatch_registry import PendingQueueDispatch, QueueDispatchRegistry
from controller.queue_file_check import check_unseen_file
from controller.scan import MultiPathActiveScanner, ScannerResult
from controller.scan.access import ScanAccess
from controller.transfer_poll import PollMembership, idle_completions
from model import ModelFile
from system import SystemFile


def _setup(tmp_path):
    pair, name = "selected", "file.bin"
    key = ModelFile.build_file_id(name, pair)
    stage, final = tmp_path / "stage", tmp_path / "final"
    stage.mkdir()
    final.mkdir()
    (stage / name).write_bytes(b"abc")
    remote = SystemFile(name, 3, False, mtime_ns=(stage / name).stat().st_mtime_ns)
    remote.path_pair_id = pair
    builder = ModelBuilder()
    builder.set_remote_files([remote])
    registry = QueueDispatchRegistry()
    dispatch = PendingQueueDispatch(0, name, pair, operation_sequence=registry.next_sequence(key),
                                    submission_started=True,
                                    requested_source=builder.get_remote_resume_source_identity(name, pair))
    registry.admit(key, dispatch)
    pending = PendingCompletions()
    access = Mock(spec=ScanAccess)
    access.remote_present.return_value = True
    binding = MoveBinding(0, 3, str(final), str(stage))
    authority = RegularAuthority("active", False, lambda *_: binding, pending.contains_scope,
                                 {}, registry.owns_file_check)
    return key, dispatch, pending, builder, registry, access, authority


def _observe(pending, authority, tmp_path, key):
    scanner = MultiPathActiveScanner({"selected": str(tmp_path / "stage")})
    pending.regular.schedule(authority, scanner.set_pending_regular_requests, lambda: None)
    started = datetime.now()
    scanner.scan()
    proofs = scanner.pop_pending_regular_proofs()
    result = ScannerResult(datetime.now(), [], generation=1, session_token="active",
                           scan_started_at=started, pending_regular_proofs=proofs)
    pending.regular.observe(result, 1, authority)
    return key in proofs


def test_queue_receipt_does_not_authorize_placement_before_handoff(tmp_path):
    key, dispatch, pending, builder, registry, access, authority = _setup(tmp_path)
    registry.acknowledge_queue(key, dispatch, LftpCompletion("accepted"))
    owner = pending.regular
    def verify():
        return check_unseen_file(key, dispatch, access, builder, owner, authority, lambda *_: False)

    assert verify() == "awaiting_probe"
    assert _observe(pending, authority, tmp_path, key)
    assert verify() == "verified"
    assert owner.current(key, authority) is None
    pending.add((dispatch.name, dispatch.path_pair_id, None))
    assert owner.current(key, authority) is None
    owner.accept_queue(key, dispatch.operation_sequence + 1)
    assert owner.current(key, authority) is None
    registry.retire(key, dispatch)
    owner.accept_queue(key, dispatch.operation_sequence)
    assert owner.current(key, authority)["root"].size == 3
    owner.take_over(key, 1)
    assert owner.current(key, authority) is None


@pytest.mark.parametrize("risk", ["source", "final", "partial", "fence", "newer", "refresh", "session",
                                  "wrong_mtime", "sidecar", "denied", "stop"])
def test_scoped_queue_check_refuses_unrelated_or_incomplete_evidence(tmp_path, risk):
    key, dispatch, pending, builder, registry, access, authority = _setup(tmp_path)
    registry.acknowledge_queue(key, dispatch, LftpCompletion("accepted"))
    def verify():
        return check_unseen_file(key, dispatch, access, builder, pending.regular, authority, lambda *_: risk == "stop")

    assert verify() == ("stopped" if risk == "stop" else "awaiting_probe")
    if risk == "final":
        (tmp_path / "final" / dispatch.name).write_bytes(b"other")
    elif risk == "partial":
        (tmp_path / "stage" / dispatch.name).write_bytes(b"a")
    elif risk == "sidecar":
        (tmp_path / "stage" / (dispatch.name + ".lftp-pget-status")).touch()
    elif risk == "wrong_mtime":
        os.utime(tmp_path / "stage" / dispatch.name, ns=(1, 1))
    _observe(pending, authority, tmp_path, key)
    if risk == "source":
        dispatch.requested_source = (3, 0)
    elif risk == "fence":
        authority.fences[(dispatch.path_pair_id, dispatch.name)] = {1: (1, "pending", None)}
    elif risk == "newer":
        registry.next_sequence(key)
    elif risk == "refresh":
        authority = authority._replace(refreshing=True)
    elif risk == "session":
        authority = authority._replace(session="new")
    elif risk == "denied":
        access.remote_present.return_value = False
    assert verify() != "verified"
    assert pending.regular.current(key, authority) is None
    assert not pending


@pytest.mark.parametrize("mode", ["rejected", "timeout", "error", "submitting", "superseded"])
def test_unconfirmed_dispatch_never_starts_an_independent_probe(tmp_path, mode):
    key, dispatch, pending, builder, registry, access, authority = _setup(tmp_path)
    if mode == "superseded":
        registry.next_sequence(key)
    if mode != "submitting":
        outcome = mode if mode in {"rejected", "error"} else "accepted"
        registry.acknowledge_queue(key, dispatch, LftpCompletion(outcome, LftpQueueResult(True, mode == "timeout")))
    assert not registry.owns_file_check(key, dispatch.operation_sequence)
    assert not pending.regular.check_queue(key, dispatch.name, dispatch.path_pair_id,
                                           dispatch.operation_sequence, authority)
    assert pending.regular.record(key) is None


@pytest.mark.parametrize("mode", ["healthy", "incomplete", "unhealthy", "busy"])
def test_only_complete_idle_membership_can_use_scoped_queue_evidence(tmp_path, mode):
    key, dispatch, _, _, registry, _, _ = _setup(tmp_path)
    registry.acknowledge_queue(key, dispatch, LftpCompletion("accepted"))
    rows = []
    if mode == "busy":
        from model.transfer import TransferStatus, TransferKind
        rows.append(TransferStatus(1, TransferKind.STREAM, TransferStatus.State.RUNNING, "peer"))
    observation = LftpStatusObservation("healthy", rows, True, datetime.now())
    source = "fresh_unhealthy" if mode == "unhealthy" else "fresh_healthy"
    poll = PollMembership.capture(LftpStatusIntake(source, rows, observation), mode != "incomplete")
    check = Mock(return_value=True)
    proven = idle_completions(poll, registry, lambda _: False, lambda _: False, lambda _: False, check_file=check)
    assert proven == ({key} if mode == "healthy" else set())
    assert check.call_count == int(mode == "healthy")
