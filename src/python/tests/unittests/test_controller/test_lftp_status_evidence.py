from datetime import datetime

from controller.lftp_status_intake import LftpStatusObservation, LftpStatusResult, LftpStatusState, StatusReceipt
from lftp import LftpJobStatus


def test_inflight_poll_keeps_running_peer_evidence_but_cannot_prove_membership():
    peer = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "peer", "/stage")
    rows = [peer]
    state = LftpStatusState()
    identities = ((peer.file_id, None, None, None, peer.type, peer.state, None),)
    result = LftpStatusResult(rows, True, True, identities, True)
    state.accept_native(result, 2, None)
    state.consume(LftpStatusObservation("healthy", rows, True, datetime.now()), 2, current_epoch=2)
    receipt = state.latest
    assert receipt is state.origin(2)
    assert list(state.membership_states(rows, 2)) == [peer.state]
    assert state.membership_states(list(rows), 2) is None
    assert state.membership_states(rows, 3) is None

    state.begin_poll(asynchronous=True)
    assert state.membership_states(rows, 2) is None
    assert state.positive.statuses is rows
    assert state.origin(2) is receipt
    state.accept_native(LftpStatusResult([], True), 2, "partial")
    assert state.positive is None
    assert state.membership_states(state.latest.statuses, 2) is None
    assert state.origin(2) is receipt
    state.retire()
    assert state.latest is state.positive is state.origin(2) is None


def test_diagnostic_credit_cannot_grant_or_withdraw_complete_membership():
    state = LftpStatusState()
    rows = []
    state.rows = rows
    state.adopted = StatusReceipt(rows, 7, None, ((), True, True, 7, None))
    assert state.membership_states(rows, 7) is None
    state.accept_native(LftpStatusResult(rows, True, complete=True), 7, None)
    state.adopted = None
    assert list(state.membership_states(rows, 7)) == []
