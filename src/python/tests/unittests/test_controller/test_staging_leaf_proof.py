from datetime import datetime
import os

import pytest

from controller import ModelBuilder
from controller.effective_local_source import merge_split_local_tree
from controller.final_leaf_inventory import portable_final_inventory
from controller.queue_staging import has_custody
from controller.scan import LocalScanner, MultiPathLocalScanner
from controller.staging_leaf_proof import (
    finalizable_staging_paths, queue_staging_leaves, remote_resume_identity, staging_leaf_reason,
    verified_complete_transfer_tree,
)
from model import ModelFile
from system import SystemFile


_STAMP = 1_700_000_000_000_000_000
_LITERAL = "leaf\ufffd"
_PAIR = "selected"


def _leaf(
        name, *, is_staging=False, size=5, mtime=_STAMP, created=True, name_lossy=None,
):
    return SystemFile(
        name, size, is_staging=is_staging, mtime_ns=mtime,
        time_created=datetime(2026, 1, 1) if created else None, name_lossy=name_lossy,
    )


def _tree(name, *children, pair=_PAIR, **kwargs):
    node = SystemFile(name, sum(child.size for child in children), is_dir=True, **kwargs)
    for child in children:
        node.add_child(child)
    node.path_pair_id = pair
    return node


def test_complete_proof_can_return_only_authorized_stage_paths_in_the_same_walk():
    remote = _tree("bundle", _tree("nested", _leaf("stage"), _leaf("final", mtime=_STAMP + 250)))
    local = _tree("bundle", _tree("nested", _leaf("stage", is_staging=True), _leaf("final")))
    assert tuple(finalizable_staging_paths(remote, local)) == ("nested/stage",)
    assert verified_complete_transfer_tree(remote, local, collect_staging_paths=True) == ("nested/stage",)
    assert verified_complete_transfer_tree(remote, local) == ()
    assert [leaf.relative_path for leaf in queue_staging_leaves(remote, local)] == ["nested/stage"]
    assert verified_complete_transfer_tree(remote, local, require_staging=False) is None


def test_queue_timestamps_are_stricter_than_staged_finalization():
    remote = _tree("bundle", _leaf("fractional"), _leaf("missing-created"), _leaf("sidecar"))
    checkpoint = _leaf("sidecar", is_staging=True)
    checkpoint.status_sidecar_ready = True
    local = _tree(
        "bundle", _leaf("fractional", is_staging=True, mtime=_STAMP + 25),
        _leaf("missing-created", is_staging=True, created=False), checkpoint,
    )
    assert tuple(finalizable_staging_paths(remote, local)) == ("fractional", "missing-created")
    assert staging_leaf_reason(remote, local, "sidecar") == "sidecar"
    assert queue_staging_leaves(remote, local) == ()
    assert verified_complete_transfer_tree(remote, local) is None


def test_whole_root_rejects_ambiguous_children_but_preserves_exact_sibling_discovery():
    stage = _tree("bundle", _tree("nested", _leaf(_LITERAL, is_staging=True, name_lossy=False)),
                  _leaf("good", is_staging=True))
    for other in (
            _tree("nested", _leaf(_LITERAL, name_lossy=True)),
            _tree("nested", _leaf(_LITERAL)),
            _tree("nested", _leaf(_LITERAL, name_lossy=True), _leaf(_LITERAL, name_lossy=False)),
    ):
        remote = _tree("bundle", other, _leaf("good"))
        assert tuple(finalizable_staging_paths(remote, stage)) == ("good",)
        assert staging_leaf_reason(remote, stage, f"nested/{_LITERAL}") is None
        assert staging_leaf_reason(remote, stage, "good") == "match"
        assert remote_resume_identity(remote, ("nested", _LITERAL)) is None
        assert verified_complete_transfer_tree(remote, stage) is None
        assert queue_staging_leaves(remote, stage) is None
        final = _tree("bundle", _tree("nested", _leaf(_LITERAL, name_lossy=False)), _leaf("good"))
        assert portable_final_inventory(remote, final, include_paths=True).paths == ("good",)


def test_disjoint_or_colliding_entries_keep_their_own_authority():
    remote = _tree("bundle", _leaf("extra", name_lossy=True), _leaf("good"))
    stage = _tree("bundle", _leaf("good", is_staging=True))
    assert tuple(finalizable_staging_paths(remote, stage)) == ("good",)
    assert [leaf.relative_path for leaf in queue_staging_leaves(remote, stage)] == ["good"]
    stage.has_staging_collision = True
    assert tuple(finalizable_staging_paths(remote, stage)) == ()
    assert queue_staging_leaves(remote, stage) == ()
    assert staging_leaf_reason(remote, stage, "good") == "collision"
    assert staging_leaf_reason(remote, stage, "extra/absent") is None


def test_builder_rejects_ambiguous_roots_without_losing_same_name_peer_or_partial_evidence():
    peer = "peer"
    key = ModelFile.build_file_id("bundle", _PAIR)
    peer_key = ModelFile.build_file_id("bundle", peer)
    stage = _tree("bundle", _leaf("good", is_staging=True))
    stage_peer = _tree("bundle", _leaf("good", is_staging=True), pair=peer)
    selected = _tree("bundle", _leaf("good"))
    duplicate = _tree("bundle", _leaf("other"))
    remote_peer = _tree("bundle", _leaf("good"), pair=peer)
    builder = ModelBuilder()
    builder.set_remote_files([duplicate, selected, remote_peer])
    builder.set_local_files([stage, stage_peer])
    assert builder.get_queue_staging_leaves(key, stage) is None
    assert builder.get_finalizable_staging_leaf_candidates() == ((peer_key, "good"),)
    assert not builder.has_verified_complete_staging_remote_identity(key)
    assert builder.has_verified_complete_staging_remote_identity(peer_key)
    assert builder.get_remote_resume_source_identity("bundle/good", _PAIR) is None
    assert builder.get_remote_resume_source_identity("bundle/good", peer) == (5, _STAMP // 1_000_000_000)
    builder.build_model()
    candidate = builder.build_authoritative_pair_roots(_PAIR, [stage], [selected, duplicate], set())
    assert candidate is not None
    assert not builder.has_verified_complete_staging_remote_identity_for_authoritative_pair(key, candidate)
    assert builder.has_verified_complete_staging_remote_identity(peer_key)
    fresh = builder.build_authoritative_pair_roots(_PAIR, [stage], [selected], set())
    assert fresh is not None
    assert builder.has_verified_complete_staging_remote_identity_for_authoritative_pair(key, fresh)
    assert not selected.name_lossy
    builder.set_remote_files([selected, remote_peer])
    assert builder.get_finalizable_staging_leaf_candidates() == tuple(sorted(((key, "good"), (peer_key, "good"))))
    assert builder.get_queue_staging_leaves(key, stage.copy()) is None
    assert [leaf.relative_path for leaf in builder.get_queue_staging_leaves(key, stage)] == ["good"]


def _scanner_sources(tmp_path, *, lossy):
    remote, stage, final = [tmp_path / name for name in ("remote", "stage", "final")]
    (remote / "bundle").mkdir(parents=True)
    (stage / "bundle").mkdir(parents=True)
    final.mkdir()
    raw = "leaf\udcff" if lossy else _LITERAL
    for target in (remote / "bundle" / raw, stage / "bundle" / _LITERAL,
                   remote / "bundle" / "good", stage / "bundle" / "good"):
        target.write_bytes(b"abcde")
        os.utime(target, ns=(_STAMP, _STAMP))
    source, = MultiPathLocalScanner([LocalScanner(str(remote), path_pair_id=_PAIR, use_temp_file=False)]).scan()
    staged, = MultiPathLocalScanner([
        LocalScanner(str(final), staging_path=str(stage), path_pair_id=_PAIR, use_temp_file=True),
    ]).scan()
    assert source.path_pair_id == staged.path_pair_id == _PAIR
    assert all(node.is_staging for node in staged.iter_children())
    builder = ModelBuilder()
    builder.set_remote_files([source])
    builder.set_local_files([staged])
    key = ModelFile.build_file_id("bundle", _PAIR)
    assert builder.get_remote_source_root(key) is source and builder.get_local_source_root(key) is staged
    return builder, key, stage, final


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX raw byte filenames")
def test_builder_uses_real_scanner_literal_provenance_and_refuses_a_lossy_remote(tmp_path):
    builder, key, _, _ = _scanner_sources(tmp_path, lossy=True)
    assert builder.get_queue_staging_leaves(key) is None
    assert builder.get_finalizable_staging_leaf_candidates() == ((key, "good"),)
    assert builder.get_finalizable_staging_leaf_candidate_reason(key, _LITERAL) is None
    assert builder.get_remote_resume_source_identity(f"bundle/{_LITERAL}", _PAIR) is None
    assert not builder.has_verified_complete_staging_remote_identity(key)


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX no-follow and hardlinks")
def test_builder_queue_candidate_still_needs_native_custody(tmp_path):
    builder, key, stage, final = _scanner_sources(tmp_path, lossy=False)
    plan = builder.get_queue_staging_leaves(key)
    assert [leaf.relative_path for leaf in plan] == ["good", _LITERAL]
    assert builder.get_finalizable_staging_leaf_candidate_reason(key, _LITERAL) == "match"
    assert builder.has_verified_complete_staging_remote_identity(key)
    assert has_custody(str(stage), str(final), "bundle", plan)
    physical = stage / "bundle" / _LITERAL
    hardlink = tmp_path / "linked"
    os.link(physical, hardlink)
    assert builder.get_queue_staging_leaves(key) == plan
    assert not has_custody(str(stage), str(final), "bundle", plan)
    hardlink.unlink()
    physical.with_name(_LITERAL + ".lftp-pget-status").write_bytes(b"checkpoint")
    assert builder.get_queue_staging_leaves(key) == plan
    assert not has_custody(str(stage), str(final), "bundle", plan)


def test_split_overlay_cannot_erase_a_lossy_stage_entry_with_matching_visible_metadata():
    source = _tree("bundle", _tree("nested", _leaf(_LITERAL, name_lossy=False)),
                   _leaf("stage"))
    retained = _tree("bundle", _tree("nested", _leaf(_LITERAL, name_lossy=False)))
    active = _tree("bundle", _tree("nested", _leaf(_LITERAL, is_staging=True, name_lossy=True)),
                   _leaf("stage", is_staging=True))
    merged = merge_split_local_tree(retained, active, source)
    assert tuple(finalizable_staging_paths(source, merged)) == ("stage",)
    assert verified_complete_transfer_tree(source, merged) is None


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX raw byte filenames")
@pytest.mark.parametrize("case", ["literal", "lossy_leaf", "lossy_parent", "duplicate_parent"])
def test_manual_retry_collision_requires_exact_remote_membership_before_native_comparison(tmp_path, case):
    final, staging, remote = (tmp_path / name for name in ("final", "stage", "remote"))
    relative = f"nested\ufffd/{_LITERAL}"
    raw_relative = {
        "literal": relative,
        "lossy_leaf": "nested\ufffd/leaf\udcff",
        "lossy_parent": "nested\udcff/" + _LITERAL,
        "duplicate_parent": relative,
    }[case]
    paths = [root / "bundle" / relative for root in (final, staging)]
    paths.append(remote / "bundle" / raw_relative)
    if case == "duplicate_parent":
        paths.append(remote / "bundle" / "nested\udcff" / _LITERAL)
    for target in paths:
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"abcde")
        os.utime(target, ns=(_STAMP, _STAMP))
    source, = MultiPathLocalScanner([LocalScanner(str(remote), path_pair_id=_PAIR, use_temp_file=False)]).scan()
    staged, = MultiPathLocalScanner([
        LocalScanner(str(final), staging_path=str(staging), path_pair_id=_PAIR, use_temp_file=True),
    ]).scan()
    builder = ModelBuilder()
    builder.set_remote_files([source])
    builder.set_local_files([staged])
    builder.build_model()
    key = ModelFile.build_file_id("bundle", _PAIR)
    assert key in builder.get_terminalizable_staging_collision_file_ids()
    exact = case == "literal"
    assert builder.has_verified_staging_collision_remote_identity(key) is exact
    assert builder.has_verified_staging_collision_remote_identity(key, claimed_paths=(relative,)) is exact
    assert builder.has_verified_staging_collision_remote_identity(
        key, claimed_paths=(relative,), retired_original=True,
    ) is exact
    assert builder.is_remote_leaf_path(key, relative) is exact
    assert builder.get_queue_collision_source_identity(key, relative, frozenset({_PAIR})) == (
        ("file", 5, _STAMP) if exact else ("unknown", None, None)
    )
    assert builder.get_queue_collision_source_identity(key, relative, frozenset()) == ("unknown", None, None)
    assert builder.get_queue_collision_source_identity(key, "absent.bin", frozenset({_PAIR})) == ("absent", None, None)
