from datetime import datetime, timedelta
from unittest.mock import Mock

import pytest

from controller.lftp_status_intake import LftpStatusIntake, LftpStatusObservation, LftpStatusState
from controller.pending_completion import PendingCompletions
from controller.pending_completion_floor import PendingCompletionProgress
from controller.transfer_progress_publication import (
    ProgressAuthority, ProgressPoll, ProgressPublication, retained_structural_mirror_identity,
)
from lftp import LftpJobStatus
from model import ActiveProgressOverlay, Model, ModelFile
from system import SystemFile


REMOTE_BYTES = 1_381_318_918_144
LATEST_BYTES = 515_000
OLDER_BYTES = 377_000
JOB_ID = 41
EPOCH = 7


def cached_owners(prior, filtered, source, expiry, lease, epoch):
    intake = LftpStatusIntake(source, filtered, LftpStatusObservation("healthy", prior))
    state = LftpStatusState(expires_at=expiry, healthy_lease=lease)
    poll = ProgressPoll(intake, state, EPOCH, {}, filtered, prior, {})
    authority = ProgressAuthority(lambda: True, lambda _: epoch, lambda _: EPOCH, lambda *_: False)
    return ProgressPublication(
        Model(), poll, authority, pending=PendingCompletions(), floors=PendingCompletionProgress(),
        clear_floor=Mock(), trace=Mock(), poll_correlation=None,
    ).healthy_cached_mirrors()


def active_folder(local_bytes: int, transferred_bytes: int) -> ModelFile:
    root = ModelFile("folder", True)
    root.path_pair_id = "pair"
    root.remote_size = REMOTE_BYTES
    root.local_size = local_bytes
    root.state = ModelFile.State.DOWNLOADING
    root.is_stoppable = True
    root.download_progress = 0
    root.transferred_size = transferred_bytes
    return root


def model_with_active_overlay(local_bytes: int) -> tuple[Model, ModelFile]:
    root = active_folder(local_bytes, OLDER_BYTES)
    model = Model()
    model.add_file(root)
    result = model.publish_active_lftp_root_counters(
        {root.file_id: ActiveProgressOverlay(0, LATEST_BYTES, 100, None)},
        {root.file_id: (JOB_ID, LftpJobStatus.Type.MIRROR.value)}, lambda _: True, lambda _: EPOCH,
    )
    assert result == ({root.file_id}, "accepted")
    return model, root


def status_for(root: ModelFile, job_id: int = JOB_ID) -> LftpJobStatus:
    status = LftpJobStatus(job_id, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, root.full_path, "")
    status.path_pair_id = root.path_pair_id
    status.total_transfer_state = LftpJobStatus.TransferState(root.transferred_size, root.remote_size, 0, 100, None)
    assert status.file_id == root.file_id
    return status


@pytest.mark.parametrize("peer_pair", ["pair", "other"])
def test_child_move_publishes_one_immutable_root_without_touching_peer_counters(peer_pair):
    model = Model()
    root = active_folder(100, 100)
    root.is_stoppable = False
    root.state = ModelFile.State.DEFAULT
    root.remote_present = root.remote_has_transferable_content = True
    model.add_file(root)
    peer = ModelFile("peer" if peer_pair == "pair" else root.name, True)
    peer.path_pair_id = peer_pair
    peer.remote_size = REMOTE_BYTES
    peer.state = ModelFile.State.DOWNLOADING
    peer.is_stoppable = True
    model.add_file(peer)
    model.start_download_snapshots()
    identity = (JOB_ID, LftpJobStatus.Type.MIRROR.value)
    counters = ActiveProgressOverlay(0, LATEST_BYTES, 100, None)
    assert model.publish_active_lftp_root_counters(
        {peer.file_id: counters}, {peer.file_id: identity}, lambda _: True, lambda _: EPOCH,
    ) == ({peer.file_id}, "accepted")
    before = model.downloads
    model.publish_child_move(root.file_id)
    model.publish_child_move(root.file_id)
    after = model.downloads
    assert after.version == before.version + 1
    previous = before.lookup("pair", root.file_id)
    current = after.lookup("pair", root.file_id)
    assert not previous.detached_file().final_move_active
    assert previous.summary.project().visible_state == "stopped"
    assert current.detached_file().final_move_active and current.record()["final_move_active"]
    assert current.summary.project().visible_state == "moving"
    assert current.summary.project().transferred == 100
    assert before.lookup(peer_pair, peer.file_id) is after.lookup(peer_pair, peer.file_id)
    assert model.active_progress_overlay(peer.file_id) == counters
    assert model.published_file_job_identity(peer.file_id) == identity


@pytest.mark.parametrize("reason", ["active", "stop", "queued", "other_child", "complete", "failure", "missing"])
def test_child_move_does_not_override_other_owners_or_terminal_states(reason):
    model = Model()
    root = active_folder(100, 100)
    root.is_stoppable = reason == "active"
    root.remote_present = reason != "missing"
    root.explicitly_stopped = reason == "stop"
    root.current_child_active = reason == "other_child"
    root.complete_local_coverage = reason == "complete"
    if reason == "queued":
        root.state = ModelFile.State.QUEUED
    if reason == "failure":
        root.state = ModelFile.State.MOVE_FAILED
    model.add_file(root)
    model.start_download_snapshots()
    before = model.downloads
    model.publish_child_move(root.file_id)
    assert model.downloads is before and not root.final_move_active


def test_stop_publishes_next_authoritative_folder_state_without_older_downloading_row():
    model, root = model_with_active_overlay(0)
    listener = Mock()
    witnessed = []

    def observe(_scope_version, _global_version, _scope_id, file_id):
        published = model.published_file(file_id)
        witnessed.append((published.state, published.explicitly_stopped, published.transferred_size))

    listener.model_version_published.side_effect = observe
    model.add_listener(listener)
    before = model.published_file(root.file_id)
    scope_version = model.scope_version(root.path_pair_id)
    model.withdraw_folder_progress_for_stop(root.file_id, EPOCH)
    model.clear_active_progress_overlays()

    assert model.published_file_with_job_identity(root.file_id) == (before, None)
    assert model.active_progress_overlay(root.file_id) is None
    assert model.scope_version(root.path_pair_id) == scope_version
    assert not witnessed

    stopped = active_folder(500_000, 500_000)
    stopped.state = ModelFile.State.DEFAULT
    stopped.is_stoppable = False
    stopped.explicitly_stopped = True
    model.update_file(stopped)

    assert witnessed == [(ModelFile.State.DEFAULT, True, 500_000)]
    assert not model.published_file(root.file_id).complete_local_coverage

    new_job = active_folder(0, 0)
    new_owner = (JOB_ID + 1, LftpJobStatus.Type.MIRROR.value)
    model.update_file(new_job, structural_job_identity=new_owner)
    assert witnessed[-1] == (ModelFile.State.DOWNLOADING, False, 0)
    assert model.published_file_job_identity(root.file_id) == new_owner


def test_stop_with_stale_lifecycle_does_not_withdraw_the_current_owner():
    model, root = model_with_active_overlay(0)

    model.withdraw_folder_progress_for_stop(root.file_id, EPOCH - 1)

    assert model.active_progress_overlay(root.file_id).transferred_size == LATEST_BYTES
    assert model.published_file_job_identity(root.file_id) == (JOB_ID, LftpJobStatus.Type.MIRROR.value)


@pytest.mark.parametrize("local_bytes", [0, 100])
@pytest.mark.parametrize("base_bytes", [0, OLDER_BYTES])
@pytest.mark.parametrize("source", ["fresh_healthy", "cached_inflight", "cached_retry"])
def test_same_mirror_job_does_not_publish_older_bytes_at_zero_percent(local_bytes, base_bytes, source):
    model, root = model_with_active_overlay(local_bytes)
    replacement = active_folder(local_bytes, base_bytes)
    if base_bytes == 0:
        replacement.download_progress = None
    witnessed = []

    def observe(_scope_version, _global_version, _scope_id, file_id):
        if file_id == root.file_id:
            witnessed.append(model.published_file(file_id).transferred_size)

    listener = Mock()
    listener.model_version_published.side_effect = observe
    model.add_listener(listener)
    status = status_for(active_folder(local_bytes, LATEST_BYTES))
    fresh = source == "fresh_healthy"
    now = datetime.now()
    expiry = now + timedelta(minutes=1)
    cached = cached_owners([status], [status], source, expiry, (expiry, EPOCH), EPOCH)
    identity = (JOB_ID, LftpJobStatus.Type.MIRROR.value)
    assert cached == ({} if fresh else {root.file_id: identity})
    model.apply_authoritative_root_replacement(
        lambda: model.update_file(replacement, structural_job_identity=identity if fresh else None),
        {root.file_id: status} if fresh else {}, lambda _: EPOCH, cached_mirror_owners=cached,
    )

    assert model.published_file(root.file_id).transferred_size == LATEST_BYTES
    assert witnessed == [LATEST_BYTES]


@pytest.mark.parametrize("boundary", [
    "reset", "new-job", "epoch", "stop", "lost-local", "changed-source", "cached-wrong-job",
])
def test_same_mirror_floor_yields_at_lifecycle_or_custody_boundary(boundary):
    model, root = model_with_active_overlay(100)
    fallback = 0 if boundary == "reset" else OLDER_BYTES
    replacement = active_folder(0 if boundary == "lost-local" else 100, fallback)
    if boundary == "stop":
        replacement.explicitly_stopped = True
        replacement.state = ModelFile.State.DEFAULT
    if boundary == "changed-source":
        replacement.remote_size -= 1
    job = JOB_ID + 1 if boundary == "new-job" else JOB_ID
    epoch = EPOCH + 1 if boundary == "epoch" else EPOCH
    fresh_statuses = {root.file_id: status_for(replacement, job)} if boundary in {"reset", "new-job"} else {}
    cached_job = JOB_ID + 1 if boundary == "cached-wrong-job" else JOB_ID
    model.apply_authoritative_root_replacement(
        lambda: model.update_file(
            replacement, structural_job_identity=(job, LftpJobStatus.Type.MIRROR.value) if fresh_statuses else None,
        ),
        fresh_statuses, lambda _: epoch,
        cached_mirror_owners={root.file_id: (cached_job, LftpJobStatus.Type.MIRROR.value)},
    )

    assert model.active_progress_overlay(root.file_id) is None
    assert model.published_file(root.file_id).transferred_size == fallback


@pytest.mark.parametrize("boundary", [
    "unhealthy", "expired", "no-healthy-receipt", "epoch", "duplicate", "removed", "cloned", "zero-bytes",
])
def test_cached_mirror_owner_requires_current_healthy_unique_previous_row(boundary):
    now = datetime.now()
    expiry = now + timedelta(minutes=-1 if boundary == "expired" else 1)
    root = active_folder(0, 0 if boundary == "zero-bytes" else LATEST_BYTES)
    status = status_for(root)
    prior = [status, status_for(root)] if boundary == "duplicate" else [status]
    filtered = [] if boundary == "removed" else [status_for(root) if boundary == "cloned" else status]

    assert cached_owners(
        prior, filtered, "cached_unhealthy" if boundary == "unhealthy" else "cached_inflight",
        expiry, None if boundary == "no-healthy-receipt" else (expiry, EPOCH),
        EPOCH + 1 if boundary == "epoch" else EPOCH,
    ) == {}


@pytest.mark.parametrize("boundary", [
    "same_owner", "same_name_other_pair", "unknown_owner", "other_job", "replaced_source", "stopped",
    "zero_local", "zero_transfer", "completed",
])
def test_cached_terminal_structural_owner_needs_current_committed_scope(boundary):
    size, transferred = 62_924_288, 62_906_020
    previous, candidate = active_folder(9_728, transferred), active_folder(20_000, transferred)
    for root in (previous, candidate):
        root.remote_size = size
        root.remote_present = True
        root.download_progress = 100
    source = SystemFile("folder", size, True, mtime_ns=1)
    candidate_source = SystemFile("folder", size, True, mtime_ns=1) if boundary == "replaced_source" else source
    published = None if boundary == "unknown_owner" else (JOB_ID, "mirror")
    cached = (JOB_ID + 1 if boundary == "other_job" else JOB_ID, "mirror")
    if boundary == "same_name_other_pair":
        candidate.path_pair_id = "other"
    elif boundary == "stopped":
        candidate.explicitly_stopped = True
    elif boundary == "zero_local":
        candidate.local_size = 0
    elif boundary == "zero_transfer":
        candidate.transferred_size = 0
    elif boundary == "completed":
        candidate.complete_local_coverage = True

    retained = retained_structural_mirror_identity(candidate, previous, published, cached, source, candidate_source)

    assert retained == (published if boundary == "same_owner" else None)
