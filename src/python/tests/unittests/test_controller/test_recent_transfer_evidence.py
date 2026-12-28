"""Recent progress is scoped to the admitted file, root, and job."""

from dataclasses import replace
from unittest.mock import Mock

from controller.model_builder import ModelBuilder
from controller.recent_transfer_evidence import RecentTransferEvidence, snapshot_root_aliases
from controller.retained_transfer_progress import LiveTransferObservation, _RecentLiveTransferSnapshot, _TransferState
from lftp import LftpJobStatus
from model import ModelFile
from system import SystemFile


_EPOCH = 1_700_000_000_000_000_000


def _status(pair, job, size=None, name="release.bin"):
    status = LftpJobStatus(job, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, name, "")
    status.path_pair_id = pair
    status.total_transfer_state = LftpJobStatus.TransferState(
        size, 100 if size is not None else None, size, 7, 3,
    )
    return status


def _snapshot(root_id, job=7, size=70, timestamp=20):
    return _RecentLiveTransferSnapshot(root_id, size, size, 7, 3, job, "pget", size, 100, timestamp)


def test_child_candidate_check_tracks_exact_keys_aliases_and_root_rebinding():
    store = RecentTransferEvidence()
    root = ModelFile.build_file_id("folder", "one")
    peer = ModelFile.build_file_id("folder", "two")
    child = ModelFile.build_file_id("folder/leaf", "one")
    aliases = snapshot_root_aliases(root)
    store[peer] = _snapshot(peer)
    assert not store.has_candidate(child, aliases)
    # An exact key must still reach the resolver even with a conflicting owner.
    store[child] = _snapshot(peer)
    assert store.has_candidate(child, aliases)
    assert store.resolve(child, root) == (None, None)
    del store[child]
    for alias in aliases:
        store[alias] = _snapshot(peer)
        assert store.has_candidate(child, aliases)
        del store[alias]
        store["folder/leaf"] = _snapshot(alias)
        store["folder/other"] = _snapshot(alias)
        assert store.has_candidate(child, aliases)
        assert store.resolve(child, root) == (None, None)
        store["folder/other"] = _snapshot(peer)
        assert store.has_candidate(child, aliases)
        assert store.resolve(child, root) == (child, _snapshot(root))
        store.evict_root(root)
        assert not store.has_candidate(child, aliases)


def test_job_lookup_visits_only_the_candidate_root_scope_and_preserves_reset_order():
    store = RecentTransferEvidence()
    root = _status("pair", 7).file_id
    for index in range(4096):
        peer = _status(f"peer-{index}", 7).file_id
        store[peer] = _snapshot(peer, size=99)
    store[root] = _snapshot(root, size=80)
    store["legacy-positive"] = _snapshot(root, size=95, timestamp=19)
    store["legacy-reset"] = _snapshot(root, size=0, timestamp=21)
    # A full store census would inspect unrelated peers with the same job ID.
    store.items = Mock(side_effect=AssertionError("global snapshot census"))
    key, snapshot = store.resolve_for_job(root, root, 7, LftpJobStatus.Type.PGET, {})
    assert key == root
    assert snapshot.size_local == 0
    assert "legacy-reset" not in store
    assert len(store) == 4098
    store.items.assert_not_called()


def test_partial_rebinding_and_eviction_cannot_mutate_another_owner_or_peer():
    store = RecentTransferEvidence()
    file_id, peer = (_status(pair, 7).file_id for pair in ("selected", "peer"))
    legacy = _snapshot("release.bin")
    store["release.bin"] = legacy
    store[peer] = _snapshot(peer, size=90)
    partial = store.copy_for_roots({"release.bin"})

    rebound_id, rebound = partial.resolve(file_id, file_id)
    assert rebound_id == file_id
    assert rebound.root_file_id == file_id
    assert (legacy.root_file_id, store["release.bin"], store[peer].size_local) == ("release.bin", legacy, 90)
    partial.evict_root(file_id)
    assert not partial
    assert len(store) == 2
    store[file_id] = replace(legacy, root_file_id=file_id)
    store.evict_root(file_id)
    assert file_id not in store
    assert store["release.bin"] is legacy


def test_unqualified_snapshot_alias_cannot_promote_another_pair_or_nested_child_to_root():
    store = RecentTransferEvidence()
    scoped = _status("selected", 7).file_id
    peer = _status("peer", 7).file_id
    store["release.bin"] = _snapshot(peer)
    nested = ModelFile.build_file_id("release.bin/child", "selected")
    store[nested] = _snapshot(scoped)

    assert store.resolve(scoped, scoped) == (None, None)
    assert store.resolve_for_job(scoped, scoped, 7, "pget", {}) == (None, None)
    assert store.resolve(nested, scoped) == (nested, store[nested])
    assert store["release.bin"].root_file_id == peer


def test_reuse_keeps_newer_counterless_owner_then_evicts_on_real_replacement():
    store = RecentTransferEvidence()
    stale = _status("pair", 6)
    replacement = _status("pair", 8)
    root = stale.file_id
    store[root] = _snapshot(root)
    caught_up = Mock(return_value=False)
    local_bytes = Mock(return_value=20)

    def reuse(status):
        observation = LiveTransferObservation(status, root, _TransferState(*status.total_transfer_state))
        return store.reuse(
            root, root, 100, observation, {}, status_for=lambda _: status,
            is_stopped=lambda *_: False, parse_transfer=_TransferState._make,
            scan_caught_up=caught_up, local_progress_bytes=local_bytes,
        )

    retained = reuse(stale)
    assert retained.newer_job
    assert retained.transfer.size_local == 70
    caught_up.assert_not_called()
    local_bytes.assert_called_once_with()
    assert reuse(replacement) is None
    assert root not in store


def test_absent_poll_releases_evidence_only_when_source_catches_up_or_lifecycle_revokes():
    store = RecentTransferEvidence()
    root = _status("pair", 7).file_id
    caught_up = Mock(side_effect=[False, True])
    local_bytes = Mock(side_effect=AssertionError("active scan growth requires a matching observation"))

    def reuse(revoked):
        return store.reuse(
            root, root, 100, None, revoked, status_for=lambda _: None,
            is_stopped=lambda *_: False, parse_transfer=_TransferState._make,
            scan_caught_up=caught_up, local_progress_bytes=local_bytes,
        )

    store[root] = _snapshot(root)
    assert reuse({}).transfer.size_local == 70
    assert reuse({}) is None
    assert not store
    store[root] = _snapshot(root)
    assert reuse({root: (7, "pget")}) is None
    assert not store
    assert [call.args for call in caught_up.call_args_list] == [(70,), (70,)]


def _regular_sources(builder, pairs, *, remote_mtime=_EPOCH):
    remote, local = [], []
    for pair in pairs:
        final_source = SystemFile("release.bin", 100, mtime_ns=remote_mtime)
        stage = SystemFile("release.bin", 25, is_staging=True, mtime_ns=_EPOCH)
        final_source.path_pair_id = stage.path_pair_id = pair
        stage.status_sidecar_ready = True
        remote.append(final_source)
        local.append(stage)
    builder.set_remote_files(remote)
    builder.set_local_files(local)
    return remote, local


def test_unrelated_running_transfer_skips_child_reuse_but_keeps_progress():
    builder = ModelBuilder(publish_rendered_roots=False)
    remote, _ = _regular_sources(builder, ("one",))
    running = _status("one", 7, 70)
    builder.set_lftp_statuses([running])
    assert builder.build_model().get_file(running.file_id).transferred_size == 70
    store = builder._ModelBuilder__recent_live_transfer_snapshots
    assert store[running.file_id].size_local == 70
    store.reuse = Mock(wraps=store.reuse)
    folders = []
    for pair in ("one", "two"):
        folder = SystemFile("wide", 32, True)
        folder.path_pair_id = pair
        for index in range(32):
            folder.add_child(SystemFile(f"part-{index}", 1))
        folders.append(folder)
    builder.set_remote_files(remote + folders)
    builder.set_lftp_statuses([_status("one", 7, 85)])
    model = builder.build_model()
    assert model.get_file(running.file_id).transferred_size == 85
    for folder in folders:
        row = model.get_file(ModelFile.build_file_id(folder.name, folder.path_pair_id))
        assert row.child_count == 32
        assert all(child.transferred_size in (None, 0) for child in row.iter_children())
        children = {child.file_id for child in row.iter_children()}
        assert children.isdisjoint(call.args[0] for call in store.reuse.call_args_list)


def test_builder_scoped_replacement_cannot_resurrect_through_status_absence_or_peer_partial():
    builder = ModelBuilder()
    _regular_sources(builder, ("selected", "peer"))
    selected, peer = _status("selected", 7, 70), _status("peer", 7, 80)
    builder.set_lftp_statuses([selected, peer])
    before = builder.build_model()
    assert before.get_file(selected.file_id).transferred_size == 70
    assert before.get_file(peer.file_id).transferred_size == 80

    replacement = _status("selected", 8)
    builder.set_lftp_statuses([replacement, peer])
    rebuilt = builder.build_model()
    assert rebuilt.get_file(selected.file_id).transferred_size is None
    assert rebuilt.get_file(selected.file_id).local_size == 25
    assert rebuilt.get_file(selected.file_id).download_progress is None
    builder.set_lftp_statuses([])
    partial = builder.build_active_transfer_roots({peer.file_id}).model
    assert partial.get_file_ids() == {peer.file_id}
    assert partial.get_file(peer.file_id).transferred_size == 80
    after_gap = builder.build_model()
    assert after_gap.get_file(selected.file_id).transferred_size is None
    assert after_gap.get_file(selected.file_id).local_size == 25
    assert after_gap.get_file(peer.file_id).transferred_size == 80


def test_restart_reuses_only_the_source_bound_display_floor_on_fresh_running_status():
    before = ModelBuilder()
    _regular_sources(before, ("pair",))
    running = _status("pair", 7, 70)
    before.set_lftp_statuses([running])
    assert before.build_model().get_file(running.file_id).transferred_size == 70
    floors = before.persisted_display_progress_floors()

    restarted = ModelBuilder()
    _regular_sources(restarted, ("pair",))
    restarted.set_persisted_display_progress_floors(floors)
    idle = restarted.build_model().get_file(running.file_id)
    assert idle.transferred_size is None
    assert idle.local_size == 25
    resumed = _status("pair", 8, 30)
    restarted.set_lftp_statuses([resumed])
    assert restarted.build_model().get_file(running.file_id).transferred_size == 70
    reset = _status("pair", 8, 0)
    restarted.set_lftp_statuses([reset])
    assert restarted.build_model().get_file(running.file_id).transferred_size == 0

    replaced_source = ModelBuilder()
    _regular_sources(replaced_source, ("pair",), remote_mtime=_EPOCH + 1_000_000_000)
    replaced_source.set_persisted_display_progress_floors(floors)
    replaced_source.set_lftp_statuses([resumed])
    assert replaced_source.build_model().get_file(running.file_id).transferred_size == 30


def test_exact_child_lookup_preserves_root_ownership_for_eviction():
    store = RecentTransferEvidence()
    root = ModelFile.build_file_id("folder", "one")
    child = ModelFile.build_file_id("folder/leaf", "one")
    store[child] = _snapshot(root)
    key, snapshot = store.resolve_for_job(child, root, 7, "pget", {})
    assert key == child
    assert snapshot.root_file_id == root
    assert store.copy_for_roots({root})[child] == snapshot
    store.evict_root(root)
    assert not store
