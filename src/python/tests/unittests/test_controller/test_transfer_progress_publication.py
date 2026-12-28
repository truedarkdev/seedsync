from copy import copy
from dataclasses import replace
from datetime import datetime, timedelta
from unittest.mock import Mock

import pytest

from controller.active_progress_publication import status_rows_by_file_id
from controller.lftp_status_intake import LftpStatusIntake, LftpStatusObservation, LftpStatusState, StatusReceipt
from controller.model_builder import ModelBuilder
from controller.pending_completion import PendingCompletions
from controller.pending_completion_floor import PendingCompletionProgress
from controller.transfer_progress_publication import ProgressAuthority, ProgressPoll, ProgressPublication
from lftp import LftpJobStatus
from model import ActiveProgressOverlay, Model, ModelFile
from system import SystemFile


def _file(*, folder=False):
    file = ModelFile("root", folder)
    file.path_pair_id = "selected"
    file.state = ModelFile.State.DOWNLOADING
    file.remote_size = 100
    file.local_size = 10
    file.download_progress = file.transferred_size = 10
    file.is_stoppable = True
    return file


def _status(job, count, kind=LftpJobStatus.Type.PGET):
    row = LftpJobStatus(job, kind, LftpJobStatus.State.RUNNING, "root", "")
    row.path_pair_id = "selected"
    row.total_transfer_state = LftpJobStatus.TransferState(count, 100, count, 3, 5)
    return row


def _turn(model, row, *, epoch=None, stopped=None, poll_source="fresh_healthy", state=None):
    rows = [row]
    intake = LftpStatusIntake(poll_source, rows, LftpStatusObservation("healthy", rows))
    poll = ProgressPoll(intake, state or LftpStatusState(), 4, status_rows_by_file_id(rows), rows, rows, {})
    return ProgressPublication(
        model, poll, ProgressAuthority(lambda: True, epoch or (lambda _: 4), lambda _: 7,
                                               stopped or (lambda *_: False)),
        pending=PendingCompletions(), floors=PendingCompletionProgress(), clear_floor=Mock(), trace=Mock(),
        poll_correlation=None,
    )


def _project(row, extra=None):
    builder = Mock()
    builder.has_only_live_progress_with_active_scan.return_value = True
    count = row.total_transfer_state.size_local

    def project(known, eligible):
        assert known(row.file_id) and eligible(row.file_id)
        if extra is not None:
            extra()
        return {row.file_id: ActiveProgressOverlay(count, count, 3, 5)}

    builder.build_read_only_lftp_root_counter_overlays.side_effect = project
    builder.record_read_only_lftp_root_counter_overlays.return_value = True
    return builder


def _peer_scan(source="cached_retry", *, stopped=False, change="bytes", nested=False):
    model = Model()
    folder = change == "topology" or nested
    model.add_file(_file(folder=folder))
    kind = LftpJobStatus.Type.MIRROR if folder else LftpJobStatus.Type.PGET
    row = _status(2, 20, kind)
    rows = [row]
    expiry = datetime.now() + timedelta(seconds=5)
    state = LftpStatusState(rows=rows, expires_at=expiry, healthy_lease=(expiry, 4),
                            adopted=StatusReceipt(rows, 4, "poll"))
    publication = _turn(model, row, state=state, poll_source=source, stopped=lambda *_: stopped)
    builder = ModelBuilder()
    remote = SystemFile("root", 100, is_dir=folder)
    remote.path_pair_id = "selected"
    if folder:
        remote.add_child(SystemFile("leaf", 100))
    builder.set_remote_files([remote])
    builder.set_lftp_statuses(rows)
    def evidence(root, before):
        size = (80 if before else 0) if change == "reset" else (10 if before else 20)
        if nested:
            leaf = SystemFile("leaf", size)
            root.add_child(leaf)
        else:
            leaf = root
        if change == "coverage":
            leaf.status_sidecar_coverage = (80 if before else 0, 100)
        if change in {"inode", "device", "progress"}:
            leaf.active_stat_witness = (2 if change == "device" and not before else 1,
                                        4 if change == "inode" and not before else 3, 5, 1, "temporary_ctime")

    if change != "added":
        prior = SystemFile("root", 10, is_dir=folder, mtime_ns=10)
        prior.path_pair_id = "selected"
        evidence(prior, True)
        builder.set_active_files([prior])
    builder.build_model()
    if source == "fresh_healthy":
        row = _status(2, 45, kind)
        state.rows = [row]
        state.adopted = StatusReceipt(state.rows, 4, "next")
        publication = _turn(model, row, state=state)
        builder.set_lftp_statuses(state.rows)
    active = SystemFile("root", 0 if change == "reset" and not nested else 20,
                        is_dir=folder or change == "type", mtime_ns=20)
    active.path_pair_id = "selected"
    evidence(active, False)
    if change == "topology":
        active.add_child(SystemFile("leaf", 20))
    elif change == "sidecar":
        active.status_sidecar_ready = True
    elif change == "collision":
        active.has_staging_collision = True
    builder.set_active_files([active], check_layout=True)
    return publication, builder


@pytest.mark.parametrize("source", ["cached_retry", "fresh_healthy"])
@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize("change", ["reset", "coverage", "inode", "device", "progress"])
def test_scan_batch_requires_continuing_measurements(source, nested, change):
    publication, builder = _peer_scan(source, change=change, nested=nested)
    publication._pending.add(("other", "selected", None))
    assert builder.has_only_live_progress_with_active_scan()
    assert publication.can_batch_peer_scan(builder) is (change == "progress")


@pytest.mark.parametrize("source", ["cached_retry", "fresh_healthy"])
@pytest.mark.parametrize("change", ["added", "type", "sidecar", "collision", "topology"])
def test_structural_active_scan_cannot_be_batched_with_a_peer_poll(source, change):
    publication, builder = _peer_scan(source, change=change)
    publication._pending.add(("other", "selected", None))
    assert not publication.can_batch_peer_scan(builder)
    assert builder.has_changes()


def test_later_progress_cannot_hide_a_pending_structural_scan():
    publication, builder = _peer_scan(change="added")
    publication._pending.add(("other", "selected", None))
    later = SystemFile("root", 30)
    later.path_pair_id = "selected"
    builder.set_active_files([later], check_layout=True)
    assert not publication.can_batch_peer_scan(builder)


@pytest.mark.parametrize("source", ["cached_retry", "cached_inflight"])
@pytest.mark.parametrize("peer", [("other", "selected"), ("root", "other")])
def test_disjoint_pending_root_can_wait_one_poll_without_consuming_the_scan(monkeypatch, source, peer):
    publication, builder = _peer_scan(source)
    publication._pending.add((*peer, None))
    start = publication._poll.state.adopted.accepted_ns
    clock = Mock(return_value=start + 100_000_000)
    monkeypatch.setattr("controller.transfer_progress_publication.monotonic_ns", clock)
    assert publication.can_batch_peer_scan(builder)
    assert builder.has_changes() and builder.has_pending_active_transfer_delta()
    assert publication._model.get_file(_file().file_id).transferred_size == 10
    state = publication._poll.state
    state.adopted = replace(state.adopted, complete=False)
    state.healthy_lease = None
    assert publication.can_batch_peer_scan(builder)
    assert not state.can_observe_absence(publication._poll.intake, 4)
    publication._pending.add(("root", "selected", None))
    assert not publication.can_batch_peer_scan(builder)
    publication._pending.discard(_file().file_id)
    clock.return_value = start + 250_000_001
    assert not publication.can_batch_peer_scan(builder)
    assert builder.has_changes()


def test_fresh_poll_reconciles_the_deferred_scan_without_leaving_dirty_overlays():
    publication, builder = _peer_scan()
    publication._pending.add(("other", "selected", None))
    assert publication.can_batch_peer_scan(builder)
    row = _status(2, 45)
    state = publication._poll.state
    state.rows = [row]
    state.adopted = StatusReceipt(state.rows, 4, "next", complete=False)
    state.healthy_lease = None
    fresh = _turn(publication._model, row, state=state)
    fresh._pending.add(("other", "selected", None))
    builder.set_lftp_statuses(state.rows)
    assert fresh.can_batch_peer_scan(builder)
    fresh.publish_direct(builder, state.rows, 1, set())
    assert not fresh.direct.accepted
    result = fresh.reconcile_delta(builder, scoped_candidate=False, annotate=lambda *_: None,
                                   trace=False, lineage=lambda *_: None)
    assert result.adopted and result.applied
    assert publication._model.get_file(row.file_id).transferred_size == 45
    assert not builder.has_changes() and not publication._model.active_progress_overlays_snapshot()


@pytest.mark.parametrize("case", [
    "retry", "unhealthy", "error", "expired", "epoch", "omitted", "duplicate",
    "missing", "legacy", "child", "stopped", "removed", "explicit", "changed",
])
def test_scan_wait_falls_back_on_lost_authority_or_overlapping_work(case):
    source = {"unhealthy": "cached_unhealthy", "error": "cached_error"}
    publication, builder = _peer_scan(source.get(case, "cached_retry"), stopped=case == "stopped")
    publication._pending.add(("other", "selected", None))
    state = publication._poll.state
    if case == "retry":
        state.retry_active = True
    elif case == "expired":
        state.expires_at = datetime.now() - timedelta(seconds=1)
    elif case == "epoch":
        state.adopted = replace(state.adopted, epoch=5)
    elif case == "omitted":
        prior = state.rows[0]
        state.rows = []
        state.adopted = replace(state.adopted, statuses=state.rows, complete=False, unobserved=(prior,))
    elif case == "duplicate":
        state.rows.append(_status(3, 10))
    elif case == "missing":
        state.adopted = None
    elif case == "legacy":
        publication._pending.add(("root", None, None))
    elif case == "child":
        publication._pending.add(("root/leaf", "selected", None))
    elif case == "removed":
        builder.set_active_files([])
    elif case == "explicit":
        builder.request_rebuild()
    elif case == "changed":
        builder.set_lftp_statuses([_status(3, 25)])
    assert not publication.can_batch_peer_scan(builder)


def test_direct_and_structural_publication_keep_one_attempt_monotonic_and_clear_on_replacement_or_stop():
    model, file = Model(), _file()
    model.add_file(file)
    row = _status(2, 60)
    publication = _turn(model, row)
    publication.publish_direct(_project(row), [row], 1, set())
    assert publication.direct.accepted
    assert model.published_file(file.file_id).transferred_size == 60

    late = _status(2, 40)
    publication = _turn(model, late)
    publication.publish_direct(_project(late), [late], 1, set())
    assert publication.direct.accepted
    publication.replace(lambda: model.update_file(copy(file)))
    assert model.published_file(file.file_id).transferred_size == 60

    new = _status(3, 20)
    publication = _turn(model, new)
    publication.publish_direct(_project(new), [new], 1, set())
    assert publication.direct.outcome == "job_identity"
    publication.replace(lambda: model.update_file(copy(file)))
    assert model.active_progress_overlay(file.file_id) is None
    _turn(model, new).publish_direct(_project(new), [new], 1, set())
    assert model.published_file(file.file_id).transferred_size == 20

    stopped = copy(file)
    stopped.explicitly_stopped = True
    stopped.state = ModelFile.State.DEFAULT
    publication = _turn(model, new, stopped=lambda *_: True)
    publication.replace(lambda: model.update_file(stopped))
    assert model.active_progress_overlay(file.file_id) is None
    assert model.published_file(file.file_id).explicitly_stopped


def test_late_projection_after_epoch_change_cannot_overwrite_or_clear_newer_progress():
    model, file = Model(), _file()
    model.add_file(file)
    row = _status(2, 99)
    epoch = 4
    publication = _turn(model, row, epoch=lambda _: epoch)
    successor = _status(3, 27)

    def handoff():
        nonlocal epoch
        epoch = 5
        model.publish_active_lftp_root_counters(
            {file.file_id: ActiveProgressOverlay(27, 27, 3, 5)}, {file.file_id: (3, "pget")},
            lambda _: True, lambda _: 7,
        )

    publication.publish_direct(_project(row, handoff), [row], 1, set())
    assert publication.direct.outcome == "lifecycle_epoch"
    publication.retire_rejected()
    assert model.active_progress_overlay_job_identities_snapshot()[file.file_id] == (successor.id, "pget")
    assert model.published_file(file.file_id).transferred_size == 27


def test_cached_mirror_confirms_owned_root_only_while_lease_matches():
    model, file = Model(), _file(folder=True)
    model.add_file(file)
    row = _status(2, 60, LftpJobStatus.Type.MIRROR)
    fresh = _turn(model, row)
    assert fresh.structural_identity(file) == (2, "mirror")
    fresh.publish_direct(_project(row), [row], 1, set())
    expiry = datetime.now() + timedelta(minutes=5)
    state = LftpStatusState(expires_at=expiry, healthy_lease=(expiry, 4))
    publication = _turn(model, row, poll_source="cached_retry", state=state)
    publication.replace(lambda: model.update_file(copy(file)))
    assert model.published_file(file.file_id).transferred_size == 60

    state.healthy_lease = (expiry, 3)
    publication.replace(lambda: model.update_file(copy(file)))
    assert model.active_progress_overlay(file.file_id) is None


def test_out_of_order_job_with_bytes_never_rewinds_the_peer_during_reconciliation():
    from unittest.mock import MagicMock

    from controller.model_updater import ModelUpdater
    from tests.unittests.test_controller.test_model_updater import TestModelUpdater

    for job, sent, expected in ((1, 25, 60), (3, 6, 6)):
        fixtures = TestModelUpdater()
        controller, _, model = fixtures._make_late_older_multi_root_fixture()
        model.start_download_snapshots()
        first, peer = "active-a.bin", "active-b.bin"
        row = fixtures._multi_root_status
        controller._Controller__lftp.status.side_effect = [
            [row(first, 2, 60, 60), row(peer, 2, 60, 60)],
            [row(first, job, sent, sent), row(peer, 2, 85, 85)],
        ]
        updater = ModelUpdater(controller)
        seen = []

        def observe(*_):
            snapshot = model.downloads.scope(None)
            seen.append(tuple(snapshot.get(key).record()["transferred_size"] for key in (first, peer)))

        try:
            updater.update()
            observe()
            listener = MagicMock()
            listener.model_version_published.side_effect = observe
            model.add_listener(listener)
            controller._lftp_status.next_poll_at = None
            controller._lftp_status.idle_authoritative = False
            updater.update()
            assert seen[0] == (60, 60) and seen[-1] == (expected, 85)
            assert all(a in (60, expected) and b in (60, 85) for a, b in seen)
            assert [b for _, b in seen] == sorted(b for _, b in seen)
        finally:
            updater.close()


def test_quiet_mirror_retirement_does_not_publish_an_old_base_when_only_its_peer_changes():
    from controller.pending_completion_floor import CapturedCompletionFloor

    for case in ("pending", "no_receipt", "other_job", "new_epoch", "stopped", "not_pending", "current_job"):
        model, file, peer = Model(), _file(folder=True), _file(folder=True)
        peer.path_pair_id = "other"
        file.download_progress = file.transferred_size = 33
        file.downloading_speed, file.eta = 3, 27
        model.add_file(file)
        model.add_file(peer)
        model.start_download_snapshots()
        active = _status(4, 6, LftpJobStatus.Type.MIRROR)
        model.publish_active_lftp_root_counters(
            {file.file_id: ActiveProgressOverlay(99, 99, 5, 1)}, {file.file_id: (2, "mirror")},
            lambda _: True, lambda _: 8 if case == "new_epoch" else 7,
        )
        other = _status(3, 75, LftpJobStatus.Type.MIRROR)
        other.path_pair_id = peer.path_pair_id
        row = active if case == "current_job" else other
        publication = _turn(model, row, stopped=lambda *_: case == "stopped")
        if case != "not_pending":
            publication._pending.add((file.name, file.path_pair_id, file.path_pair_name))
        if case != "no_receipt":
            publication._floors.register(
                file.file_id, CapturedCompletionFloor((99, 99), (1 if case == "other_job" else 2, "mirror")),
            )
        # The transfer engine no longer supplies a direct projection. The
        # scan has only a peer mutation, so this root has no diff of its own.
        builder = _project(row)
        builder.build_read_only_lftp_root_counter_overlays.side_effect = lambda *_: {}
        publication.publish_direct(builder, [row], 1, set())
        assert publication.direct.clear_pending
        publication.replace(lambda: model.update_file(copy(peer)), target=peer.file_id)
        publication.clear_before_adoption(publication.replace)
        assert model.active_progress_overlay(file.file_id) is None
        published = model.published_file(file.file_id)
        expected = 99 if case == "pending" else 33
        assert (published.download_progress, published.transferred_size) == (expected, expected), case
        assert model.downloads.scope(file.path_pair_id).get(file.file_id).record()["transferred_size"] == expected
        if case == "pending":
            assert (published.downloading_speed, published.eta) == (None, None)


def test_peer_publication_during_projection_cannot_cancel_or_retire_independent_jobs():
    for same_pair in (True, False):
        model = Model()
        model.start_download_snapshots()
        root = _file()
        peer = ModelFile("peer" if same_pair else "root", False)
        peer.path_pair_id = root.path_pair_id if same_pair else "other"
        peer.state = ModelFile.State.DOWNLOADING
        peer.remote_size = 100
        peer.local_size = peer.transferred_size = peer.download_progress = 10
        peer.is_stoppable = True
        model.add_file(root)
        model.add_file(peer)

        def publish_peer():
            result = model.publish_active_lftp_root_counters(
                {peer.file_id: ActiveProgressOverlay(77, 77, 3, 5)}, {peer.file_id: (3, "pget")},
                lambda _: True, lambda _: 7,
            )
            assert result[1] == "accepted"

        row = _status(2, 60)
        publication = _turn(model, row)
        publication.publish_direct(_project(row, publish_peer), [row], 1, set())
        assert publication.direct.accepted
        assert model.published_file(root.file_id).transferred_size == 60
        assert model.published_file(peer.file_id).transferred_size == 77
        assert model.active_progress_overlay_job_identities_snapshot() == {
            root.file_id: (2, "pget"), peer.file_id: (3, "pget"),
        }
