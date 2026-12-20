from copy import copy
from datetime import datetime, timedelta
from unittest.mock import Mock

from controller.active_progress_publication import status_rows_by_file_id
from controller.lftp_status_intake import LftpStatusIntake, LftpStatusObservation, LftpStatusState
from controller.pending_completion import PendingCompletions
from controller.pending_completion_floor import PendingCompletionProgress
from controller.transfer_progress_publication import ProgressAuthority, ProgressPoll, ProgressPublication
from lftp import LftpJobStatus
from model import ActiveProgressOverlay, Model, ModelFile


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
