from controller import ModelBuilder
from lftp import LftpJobStatus
from model import ModelFile
from system import SystemFile


def file_for_pair(pair, size, *, stage=False):
    source = SystemFile("payload.bin", size, is_staging=stage)
    source.path_pair_id = pair
    return source


def running(pair, job_id, amount):
    status = LftpJobStatus(job_id, LftpJobStatus.Type.GET, LftpJobStatus.State.RUNNING, "payload.bin", "")
    status.path_pair_id = pair
    status.total_transfer_state = LftpJobStatus.TransferState(
        amount, 1000, amount // 10 if amount is not None else None, 40, 6,
    )
    return status


def test_missing_status_and_stop_reuse_prior_bytes_until_exact_job_replacement():
    builder = ModelBuilder()
    selected, peer = "pair-selected", "pair-peer"
    selected_id = ModelFile.build_file_id("payload.bin", selected)
    peer_id = ModelFile.build_file_id("payload.bin", peer)
    builder.set_remote_files([file_for_pair(selected, 1000), file_for_pair(peer, 1000)])
    builder.set_local_files([file_for_pair(selected, 120, stage=True), file_for_pair(peer, 50, stage=True)])
    peer_status = running(peer, 7, 620)
    builder.set_lftp_statuses([running(selected, 7, 410), peer_status])

    warm = builder.build_model()
    assert warm.get_file(selected_id).transferred_size == 410
    assert warm.get_file(selected_id).is_stoppable
    assert warm.get_file(peer_id).transferred_size == 620
    assert builder.build_model() is warm

    builder.set_lftp_statuses([peer_status])
    unobserved = builder.build_model().get_file(selected_id)
    assert unobserved.state is ModelFile.State.DOWNLOADING
    assert unobserved.transferred_size == 410
    assert not unobserved.is_stoppable

    builder.set_stopped_files({selected_id})
    stopped = builder.build_model()
    row = stopped.get_file(selected_id)
    assert row.state is ModelFile.State.DEFAULT
    assert row.explicitly_stopped and not row.is_stoppable
    assert (row.transferred_size, row.download_progress, row.downloading_speed, row.eta) == (410, 41, None, None)
    assert stopped.get_file(peer_id).transferred_size == 620

    builder.set_stopped_files(set())
    builder.set_lftp_statuses([running(selected, 8, None), peer_status])
    partial = builder.build_active_transfer_roots({selected_id})
    assert partial.model.get_file_ids() == {selected_id}
    assert selected_id not in partial.retained_stopped_transfer_snapshots
    assert selected_id not in partial.recent_live_transfer_snapshots
    replacement = builder.build_model()
    row = replacement.get_file(selected_id)
    assert partial.model.get_file(selected_id) == row
    assert row.state is ModelFile.State.DOWNLOADING and not row.explicitly_stopped
    assert (row.transferred_size, row.download_progress) == (None, None)
    assert replacement.get_file(peer_id).transferred_size == 620

    builder.set_lftp_statuses([running(selected, 8, 0), peer_status])
    fresh = builder.build_model()
    assert fresh.get_file(selected_id).transferred_size == 0
    assert fresh.get_file(peer_id).transferred_size == 620


def test_completed_stop_retires_old_checkpoint_and_later_stage_scan_supplies_its_own_bytes():
    def tree(size, *, stage=False):
        root = SystemFile("bundle", size, is_dir=True, is_staging=stage)
        child = SystemFile("leaf.bin", size, is_staging=stage, mtime_ns=1_000_000_000)
        child.status_sidecar_ready = stage
        root.add_child(child)
        return root

    builder = ModelBuilder()
    builder.set_remote_files([tree(1000)])
    builder.set_local_files([tree(200, stage=True)])
    status = LftpJobStatus(7, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "bundle", "")
    status.total_transfer_state = LftpJobStatus.TransferState(410, 1000, 41, 40, 6)
    builder.set_lftp_statuses([status])
    assert builder.build_model().get_file("bundle").transferred_size == 410
    builder.set_stopped_files({"bundle"})
    assert builder.build_model().get_file("bundle").state is ModelFile.State.DEFAULT

    builder.set_lftp_statuses([])
    builder.set_local_files([tree(1000)])
    done = builder.build_model().get_file("bundle")
    assert done.state is ModelFile.State.DOWNLOADED
    assert (done.transferred_size, done.download_progress) == (1000, 100)
    assert not done.is_stoppable
    assert not builder.recent_live_transfer_snapshot_identities({"bundle"})

    builder.set_local_files([tree(200, stage=True)])
    rebuilt = builder.build_model().get_file("bundle")
    assert rebuilt.state is ModelFile.State.DEFAULT
    assert (rebuilt.transferred_size, rebuilt.download_progress) == (200, 20)
    assert not rebuilt.is_stoppable
