"""Scoped Stage evidence through the actual scanner and model renderers."""

import os
from unittest.mock import patch

import pytest

from controller.effective_local_source import inspect_split_source_presence, merge_split_local_tree
from controller.local_render_sources import LocalRenderSources
from controller.model_builder import ModelBuilder
from controller.scan import LocalScanner, MultiPathActiveScanner
from lftp import LftpJobStatus
from model import ModelFile
from system import SystemFile


EPOCH = 1_700_000_000_000_000_000


def test_split_source_presence_records_collision_only_when_stage_is_absent():
    root = SystemFile("folder", 3, True)
    branch = SystemFile("nested", 3, True)
    leaf = SystemFile("leaf.bin", 3)
    root.add_child(branch)
    branch.add_child(leaf)
    assert inspect_split_source_presence(root) == (False, False, None, False)

    leaf.has_staging_collision = True
    assert inspect_split_source_presence(root) == (False, True, None, False)

    stage = SystemFile("stage.bin", 0, is_staging=True)
    branch.add_child(stage)
    assert inspect_split_source_presence(root) == (True, None, None, False)


def test_split_merge_preserves_unshadowed_final_and_exact_overlap_identity():
    def tree(name, *children, staging=False):
        root = SystemFile(name, sum(child.size for child in children), True, is_staging=staging)
        root.path_pair_id = "selected"
        for child in children:
            root.add_child(child)
        return root

    def leaf(name, size, offset=0, *, staging=False):
        return SystemFile(name, size, mtime_ns=EPOCH + offset, is_staging=staging)

    stored_z, stored_a = leaf("z", 10), leaf("a", 9)
    history = tree("history", stored_z, stored_a, leaf("stale", 8))
    remote_history = tree("history", leaf("a", 9, 400), leaf("z", 10, 300))
    old_duplicate, final_duplicate = leaf("duplicate", 3, staging=True), leaf("duplicate", 5)
    stored_overlap, active_overlap = leaf("overlap", 4), leaf("overlap", 4, staging=True)
    ongoing = leaf("ongoing", 2, staging=True)
    ongoing.status_sidecar_ready = True
    local = tree("release", stored_overlap, history, old_duplicate, final_duplicate)
    active = tree("release", active_overlap, leaf("duplicate", 4, staging=True), ongoing, staging=True)
    remote = tree("release", remote_history, leaf("duplicate", 5), leaf("overlap", 4))

    merged = merge_split_local_tree(local, active, remote)

    duplicate, second, retained, current, overlap = list(merged.iter_children())
    assert [entry.name for entry in merged.iter_children()] == [
        "duplicate", "duplicate", "history", "ongoing", "overlap",
    ]
    assert duplicate.is_staging and duplicate.size == 4
    assert second is final_duplicate
    assert list(retained.iter_children()) == [stored_z, stored_a]
    assert current is ongoing and current.status_sidecar_ready
    assert not overlap.is_staging and not overlap.has_staging_collision and overlap.has_staging_origin
    assert not merged.is_staging and merged.has_staging_origin and merged.path_pair_id == "selected"
    assert merged.size == 34 and local.size == 39


def test_published_final_survives_empty_stage_scan_with_same_name_peer_progress(tmp_path):
    final_pair, peer_pair = "pair-final", "pair-active"
    name = "bundle"
    final_id, peer_id = (ModelFile.build_file_id(name, pair) for pair in (final_pair, peer_pair))
    final_parent = tmp_path / "final"
    path = final_parent / name / "payload.bin"
    path.parent.mkdir(parents=True)
    path.write_bytes(b"f" * 80)
    os.utime(path, ns=(EPOCH, EPOCH))
    os.utime(path.parent, ns=(EPOCH, EPOCH))
    final_stat = path.stat()
    local, = LocalScanner(str(final_parent), use_temp_file=False).scan()
    local.path_pair_id = final_pair

    remotes = []
    for pair, size in ((final_pair, 80), (peer_pair, 120)):
        source = tmp_path / ("source-" + pair)
        payload = source / name / "payload.bin"
        payload.parent.mkdir(parents=True)
        payload.write_bytes(b"f" * size)
        os.utime(payload, ns=(EPOCH, EPOCH))
        os.utime(payload.parent, ns=(EPOCH + 2_000_000_000, EPOCH + 2_000_000_000))
        remote, = LocalScanner(str(source), use_temp_file=False).scan()
        remote.path_pair_id = pair
        remotes.append(remote)

    final_stage, peer_stage = tmp_path / "stage-final", tmp_path / "stage-peer"
    final_stage.mkdir()
    peer_stage_leaf = peer_stage / name / "payload.bin"
    peer_stage_leaf.parent.mkdir(parents=True)
    peer_stage_leaf.write_bytes(b"p" * 23)
    scanner = MultiPathActiveScanner({final_pair: str(final_stage), peer_pair: str(peer_stage)})

    def scan(scopes):
        scanner.set_active_files([(name, scope, scope) for scope in scopes])
        for _ in range(8):
            active = scanner.scan()
            if {root.path_pair_id for root in active} == set(scopes):
                return active
        pytest.fail("Exact requested Active Stage scopes were not observed")

    def peer_status(size):
        status = LftpJobStatus(7, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, name, "")
        status.path_pair_id = peer_pair
        status.total_transfer_state = LftpJobStatus.TransferState(size, 120, size * 100 // 120, 9, None)
        return status

    builder = ModelBuilder()
    builder.set_remote_files(remotes)
    builder.set_local_files([local])
    try:
        builder.set_active_files(scan((peer_pair,)))
        builder.set_lftp_statuses([peer_status(23)])
        prior = builder.build_model()
        final_before = prior.published_file(final_id)
        assert final_before.complete_local_coverage and final_before.local_size == 80
        assert prior.published_file(peer_id).transferred_size == 23

        (final_stage / name).mkdir()
        peer_stage_leaf.write_bytes(b"p" * 51)
        active = scan((final_pair, peer_pair))
        empty, = (root for root in active if root.path_pair_id == final_pair)
        assert empty.size == 0 and not list(empty.iter_children())
        builder.set_active_files(active)
        assert empty.is_staging
        builder.set_lftp_statuses([peer_status(51)])

        scoped = builder.build_active_transfer_roots({final_id, peer_id}).model
        assert scoped is not None
        full = builder.build_model()
        assert full._model_builder_candidate_local_source_origins[final_id] == "final"
        for model in (scoped, full):
            final_after = model.published_file(final_id)
            assert final_after.state == final_before.state == ModelFile.State.DOWNLOADED
            assert final_after.local_size == 80 and final_after.complete_local_coverage
            assert not final_after.final_move_pending
            peer = model.published_file(peer_id)
            assert peer.state == ModelFile.State.DOWNLOADING and peer.transferred_size == 51

        builder.set_lftp_statuses([peer_status(69)])
        overlay = builder.build_read_only_lftp_root_counter_overlays({final_id, peer_id})
        assert overlay is not None and set(overlay) == {peer_id}
        assert overlay[peer_id].transferred_size == 69
        following = builder.build_model()
        assert following.published_file(final_id).state == ModelFile.State.DOWNLOADED
        assert following.published_file(peer_id).transferred_size == 69
        assert path.stat().st_ino == final_stat.st_ino and path.read_bytes() == b"f" * 80
    finally:
        scanner.close()


def test_source_selection_keeps_split_and_empty_stage_reasons_distinct():
    from controller.effective_local_source import (
        RetainedSourceEvidence, SplitSourceEvidence, select_effective_local_source,
    )

    local = RetainedSourceEvidence(local_staging=True)
    for evidence in (SplitSourceEvidence(strict_final_leaf=True),
                     SplitSourceEvidence(portable_unshadowed_final=True),
                     SplitSourceEvidence(collision_descendant=True)):
        assert select_effective_local_source(evidence, local) == ("split", "split_merge", False)

    split = SplitSourceEvidence()
    assert select_effective_local_source(split, local) == ("local", "local_staging_retained", False)
    assert select_effective_local_source(split, RetainedSourceEvidence(
        empty_stage_retention="retired",
    )) == ("local", "local_retained_over_empty_active_staging", True)
    assert select_effective_local_source(split, RetainedSourceEvidence(
        empty_stage_retention="counterless_mirror",
    )) == ("local", "local_retained_during_counterless_mirror", True)
    assert select_effective_local_source(split, RetainedSourceEvidence(
        empty_stage_retention="selected",
    )) == ("local", "selected_final_retained_over_empty_staging", False)
    assert select_effective_local_source(split, RetainedSourceEvidence()) == ("active", "active_selected", False)


def test_terminal_collision_coverage_preserves_ordered_leaf_evidence():
    from controller.effective_local_source import effective_local_covers_completion

    remote = SystemFile("release", 20, True)
    remote.add_child(SystemFile("first", 100))
    remote.add_child(SystemFile("second", 10))
    remote.add_child(SystemFile("first", 10))
    local = SystemFile("release", 20, True)
    local.has_staging_collision = True
    local.add_child(SystemFile("first", 1))
    local.add_child(SystemFile("second", 10))
    local.add_child(SystemFile("first", 10))
    seen = []

    def observe(source, target, collision):
        seen.append((source.name, source.size, target.size, collision))
        raise RuntimeError("optional observation failed")

    assert effective_local_covers_completion(
        remote, local, terminal_collision=True, collision_leaf_observer=observe,
    )
    assert seen == [("first", 10, 10, True), ("second", 10, 10, True)]
    assert not effective_local_covers_completion(remote, local)

    staged = SystemFile("release", 20, True, is_staging=True)
    assert effective_local_covers_completion(remote, staged)
    assert not effective_local_covers_completion(remote, staged, terminal_collision=True)


def test_single_root_coverage_uses_only_selected_split_source():
    builder = ModelBuilder()
    remote, local, active = [], [], []
    for pair in ("selected", "same-name-peer"):
        source = SystemFile("release", 20, True)
        retained = SystemFile("release", 14, True)
        stage = SystemFile("release", 10, True)
        for root in (source, retained, stage):
            root.path_pair_id = pair
        source.add_child(SystemFile("final", 10, mtime_ns=EPOCH))
        source.add_child(SystemFile("current", 10, mtime_ns=EPOCH))
        retained.add_child(SystemFile("final", 10, mtime_ns=EPOCH))
        retained.add_child(SystemFile("current", 4, is_staging=True, mtime_ns=EPOCH))
        stage.add_child(SystemFile("current", 10, mtime_ns=EPOCH))
        remote.append(source)
        local.append(retained)
        active.append(stage)
    builder.set_remote_files(remote)
    builder.set_local_files(local)
    builder.set_active_files(active)
    selected = ModelFile.build_file_id("release", "selected")
    select_split = LocalRenderSources._split_evidence

    def select_exact(owner, file_id, *args):
        assert file_id == selected
        return select_split(owner, file_id, *args)

    with patch.object(LocalRenderSources, "_split_evidence", autospec=True, side_effect=select_exact):
        assert builder.has_complete_local_coverage(selected)
        assert builder.has_verified_complete_staging_remote_identity(selected)
        assert not builder.has_unresolved_staging_collision(selected)
        assert builder.get_staging_collision_relative_paths(selected) == ()
