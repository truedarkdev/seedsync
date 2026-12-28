from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from controller.active_progress_publication import status_rows_by_file_id
from controller.final_folder_presentation import FinalFolderPresentationHolds
from controller.lftp_status_intake import LftpStatusObservation, LftpStatusState
from controller.model_builder import ModelBuilder
from controller.pending_completion import PendingCompletions
from controller.pending_completion_floor import PendingCompletionProgress
from controller.render_choice import ProgressiveRoots
from controller.transfer_progress_publication import ProgressAuthority, ProgressPoll, ProgressPublication
from model import ActiveProgressOverlay, Model, ModelFile
from model.transfer import TransferCounters, TransferKind, TransferPoll, TransferStatus
from system import SystemFile


def _progressive_scan(observation, case=None, base=10):
    model = Model()
    model.start_download_snapshots()
    rows, jobs, counters = [], {}, {}
    for job, pair, name, kind in (
        (1, "one", "file", TransferKind.SEGMENTED),
        (2, "one", "folder", TransferKind.FOLDER_WORK),
        (3, "two", "file", TransferKind.SEGMENTED),
    ):
        root = ModelFile(name, kind.is_folder)
        root.path_pair_id = pair
        root.remote_size = 100
        root.local_size = root.download_progress = root.transferred_size = base
        root.state = ModelFile.State.DOWNLOADING
        root.is_stoppable = True
        model.add_file(root)
        row = TransferStatus(job, kind, TransferStatus.State.RUNNING, name)
        row.path_pair_id = pair
        row.total_transfer_state = TransferCounters(50 + job, 100, 50 + job, 3, 5)
        rows.append(row)
        jobs[root.file_id] = (job, kind.value)
        counters[root.file_id] = ActiveProgressOverlay(50 + job, 50 + job, 3, 5)
    assert model.publish_active_lftp_root_counters(counters, jobs, lambda _: True, lambda _: 7)[1] == "accepted"
    before = model.downloads
    file = rows[0]
    if case == "new_job":
        file.id += 1
    if case == "duplicate":
        rows.append(file)
    if case == "queued":
        file.state = TransferStatus.State.QUEUED
    if case in {"reset", "lower", "counterless"}:
        count = {"reset": 0, "lower": 20, "counterless": None}[case]
        file.total_transfer_state = TransferCounters(count, 100, count, 3, 5)
    if case == "missing_owner":
        assert model.clear_published_file_job_identity_if_matches(file.file_id, jobs[file.file_id])
    state = LftpStatusState()
    if case == "omitted":
        state.accept_native(TransferPoll(rows, True, complete=True), 4, "prior")
        state.consume(LftpStatusObservation("healthy", rows, True, datetime.now()), 4, current_epoch=4)
    observed = rows[1:] if case == "omitted" else rows
    state.accept_native(TransferPoll(observed, True, complete=False, positive=True), 4, "poll")
    intake = state.consume(LftpStatusObservation("healthy", observed, True, datetime.now()), 4, current_epoch=4)
    assert state.healthy_lease is None and state.origin(4) is not None
    if case == "omitted":
        assert state.origin(4).unobserved == (file,)
        assert state.peers is None  # The omitted file has no continuing folder lease.
    if case == "expired":
        state.expires_at = datetime.now() - timedelta(seconds=1)
    if case == "no_receipt":
        state.adopted = None
    if observation != "healthy":
        intake = state.consume(LftpStatusObservation(observation), 4, current_epoch=4)
        assert intake.source in {"cached_inflight", "cached_retry"}
    pending = PendingCompletions()
    progress = ProgressPublication(
        model, ProgressPoll(intake, state, 4, status_rows_by_file_id(observed), observed, rows, {}),
        ProgressAuthority(lambda: True, lambda _: 4, lambda _: 8 if case == "new_epoch" else 7,
                          lambda *_: case == "stopped"),
        pending=pending, floors=PendingCompletionProgress(), clear_floor=Mock(), trace=Mock(), poll_correlation=None,
    )
    if observation == "healthy":
        assert progress.statuses[file.file_id] is file
    else:
        assert set(progress.statuses) == ({file.file_id} if case == "duplicate" else set())
    # A same-pair peer and a same-name root in a different pair are independent.
    selected = SystemFile("file", 101)
    selected.path_pair_id = "two"
    peer = SystemFile("other", 80)
    peer.path_pair_id = "one"
    scan = SimpleNamespace(
        result=SimpleNamespace(local_files=[], remote_files=[selected, peer], unknown=set()),
        before=SimpleNamespace(local_unknown=set()), intake=Mock(),
    )
    folders = SimpleNamespace(
        model=model, controller=SimpleNamespace(_pending_completions=pending), annotate=Mock(),
        holds=FinalFolderPresentationHolds(),
    )
    roots = ProgressiveRoots(True)
    roots.publish(
        {("two", "file"), ("one", "other")}, folders=folders, scan_wave=scan,
        transfer=SimpleNamespace(progress=progress, observations=Mock(roots=Mock(return_value=()))),
        model_builder=ModelBuilder(), evidence=Mock(),
    )
    assert roots.applied
    assert model.get_file(rows[2].file_id).remote_size == 101
    assert model.active_progress_overlay(rows[2].file_id) is None
    return model, rows, before, counters, jobs


@pytest.mark.parametrize("observation", ["inflight", "not_due"])
@pytest.mark.parametrize("base", [0, 10])
def test_partial_scan_cannot_revoke_progress_for_unselected_jobs(observation, base):
    model, rows, before, counters, jobs = _progressive_scan(observation, base=base)
    for row in rows[:2]:
        key = row.file_id
        prior = before.scope("one").get(key)
        assert prior.record()["transferred_size"] == row.total_transfer_state.size_local
        assert model.downloads.scope("one").get(key) is prior
        assert model.active_progress_overlay(key) == counters[key]
        assert model.published_file_with_job_identity(key)[1] == jobs[key]


@pytest.mark.parametrize("case", [
    "new_job", "duplicate", "queued", "reset", "lower", "counterless",
    "missing_owner", "omitted", "expired", "no_receipt", "new_epoch", "stopped",
])
@pytest.mark.parametrize("base", [0, 10])
def test_partial_scan_cannot_protect_unconfirmed_peer_progress(case, base):
    model, rows, *_ = _progressive_scan("inflight", case, base)
    assert model.active_progress_overlay(rows[0].file_id) is None


@pytest.mark.parametrize("case", ["reset", "new_job"])
def test_fresh_reset_or_new_job_retires_confirmed_zero_base_progress(case):
    model, rows, *_ = _progressive_scan("healthy", case, base=0)
    assert model.active_progress_overlay(rows[0].file_id) is None
