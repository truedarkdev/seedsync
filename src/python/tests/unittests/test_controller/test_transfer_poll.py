"""Contracts between an engine observation, display and completion decisions."""

from datetime import datetime

import pytest

from controller.lftp_status_intake import LftpStatusIntake, LftpStatusObservation, LftpStatusState, StatusReceipt
from controller.queue_dispatch_registry import PendingQueueDispatch
from controller.transfer_poll import PollMembership, PollScope, QueueProjection, RunningOwners, idle_completions
from model import ModelFile
from model.transfer import TransferCounters, TransferExit, TransferKind, TransferPoll, TransferStatus


def running(name, job=1, pair="one"):
    row = TransferStatus(job, TransferKind.FOLDER_WORK, TransferStatus.State.RUNNING, name)
    row.path_pair_id = pair
    return row


def poll(rows, complete=True, healthy=True):
    observation = LftpStatusObservation("healthy" if healthy else "unhealthy", rows, True, datetime.now())
    intake = LftpStatusIntake("fresh_healthy" if healthy else "fresh_unhealthy", rows, observation)
    return PollMembership.capture(intake, complete)


def test_scope_and_filtered_owners_keep_raw_membership_separate_from_display():
    prior = [running("previous")]
    previous = {("missing", "one", "pair")}
    scope = PollScope.capture(5, prior, [("visible", "one", None)], previous)
    assert scope.active == {ModelFile.build_file_id(name, "one") for name in ("previous", "missing", "visible")}
    visible, missing, new = running("visible"), running("missing"), running("new")
    raw = [visible, missing, new, running("new", job=2)]
    membership = poll(raw)
    assert membership.duplicates == {new.file_id}
    assert membership.counts[new.file_id] == 2
    filtered = membership.filter({missing.file_id, new.file_id}, {})
    assert filtered == [visible]
    owners = RunningOwners.compare(raw, filtered, scope.previous)
    assert owners.visible == [("visible", "one", None)]
    assert set(owners.continuing) == previous | set(owners.visible)
    replacement = running("missing", job=3)
    assert membership.filter({missing.file_id, new.file_id}, {missing.file_id: replacement}) == [visible, replacement]


def test_exit_requires_exact_complete_receipt_and_absent_scope():
    rows = [running("same")]
    retained = TransferExit("same", "two", None, (2, "mirror"), "failed")
    conflict = retained._replace(pair="one")
    receipt = StatusReceipt(rows, 5, None, exits=(retained, conflict))
    assert poll(rows).exits(receipt) == (retained,)
    assert poll(list(rows)).exits(receipt) == ()
    assert poll(rows, complete=False).exits(receipt) == ()
    assert poll(rows, healthy=False).exits(receipt) == ()
    assert poll(rows).exits(None) == ()


@pytest.mark.parametrize("final, handoff", [(True, True), (False, True), (True, False)])
def test_queue_handoff_only_changes_the_render_on_a_final_scan(final, handoff):
    visible, queued, retired = running("visible"), running("queued"), running("retired")
    queued.state = retired.state = TransferStatus.State.QUEUED
    entries = {("queued", "one", None)} if handoff else set()
    result = QueueProjection.select([visible], [visible, queued, retired], entries, {retired.file_id}, (),
                                    final_scan=final)
    assert result.displayed == [visible, queued]
    assert result.consumed == ([visible] if final and handoff else result.displayed)


def test_fast_completion_keeps_other_pending_queues_visible_on_the_same_scan():
    completed, sibling = running("folder"), running("sibling")
    peer = running("folder", pair="other")
    pending = [completed, sibling, peer]
    for row in pending:
        row.state = TransferStatus.State.QUEUED
    result = QueueProjection.select([], pending, {("folder", "one", None)}, set(), (), final_scan=True)
    assert result.displayed == pending
    assert result.consumed == [sibling, peer]


def test_only_idle_complete_observation_and_verified_pair_can_settle_an_unseen_dispatch():
    pending = {key: PendingQueueDispatch(0, key, key) for key in ("valid", "stale", "partial", "wrong", "error")}

    def verified(key):
        if key == "error":
            raise ValueError()
        return key != "wrong"

    checks = pending, lambda pair: pair != "stale", lambda key: key != "partial", verified
    assert idle_completions(poll([]), *checks) == {"valid"}
    assert idle_completions(poll([], complete=False), *checks) == set()
    assert idle_completions(poll([], healthy=False), *checks) == set()
    assert idle_completions(poll([running("filtered")]), *checks) == set()
    assert idle_completions(poll([]), pending, None, None, None) == set()


def test_a_partial_poll_and_command_can_only_narrow_and_never_renew_peer_ownership():
    state = LftpStatusState()
    peer, other = running("peer"), running("other", job=2)
    peer.total_transfer_state = other.total_transfer_state = TransferCounters(50, 100, 50, 5, 10)
    rows = [peer, other]
    state.consume(LftpStatusObservation("healthy", rows, True, datetime.now()), 4, current_epoch=4)
    expiry = state.expires_at
    state.retire(epoch=5, peers={peer.file_id, other.file_id})
    assert state.peers.jobs == {peer.file_id: (1, "mirror"), other.file_id: (2, "mirror")}
    for _ in range(2):
        subset = [other]
        state.accept_native(TransferPoll(subset, True, complete=False), 5, None)
        state.consume(LftpStatusObservation("healthy", subset, True, datetime.now()), 5, current_epoch=5)
        assert state.peers.jobs == {peer.file_id: (1, "mirror")}
        assert state.peers.expires == expiry
        assert state.include_unobserved(subset, 5, set(), lambda *_: False) == [other, peer]
    state.retire(epoch=6, peers={peer.file_id, other.file_id})
    assert state.peers.jobs == {peer.file_id: (1, "mirror")}
    state.consume(LftpStatusObservation("healthy", [], True, datetime.now()), 6, current_epoch=6)
    assert state.peers is None


@pytest.mark.parametrize("reason", ["zero", "ambiguous", "replaced", "unhealthy"])
def test_a_zero_ambiguous_stale_or_failed_observation_cannot_lease_peer_progress(reason):
    state = LftpStatusState()
    row = running("peer")
    row.total_transfer_state = TransferCounters(0 if reason == "zero" else 10, 100, 0, None, None)
    rows = [row, row] if reason == "ambiguous" else [row]
    kind = "unhealthy" if reason == "unhealthy" else "healthy"
    state.consume(LftpStatusObservation(kind, rows, True, datetime.now()), 4, current_epoch=4)
    state.retire(epoch=6 if reason == "replaced" else 5, peers={row.file_id})
    assert state.peers is None
