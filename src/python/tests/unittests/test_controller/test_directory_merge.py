import os
import sys
from logging import getLogger

import pytest

from controller import child_placement, directory_merge, placement_publication
from controller.collision_work import CollisionWork
from controller.model_builder import ModelBuilder
from controller.native_child_placement import NativeChildRecovery
from controller.placement_artifacts import StagingArtifactBlocked, StagingArtifactScope
from system import SystemFile


pytestmark = pytest.mark.skipif(not sys.platform.startswith("linux"), reason="requires Linux mount evidence")


@pytest.fixture
def flat_merge(tmp_path):
    source, final = tmp_path / "stage" / "split", tmp_path / "final" / "split"
    source.mkdir(parents=True)
    final.mkdir(parents=True)
    (source / "selected.bin").write_bytes(b"selected")
    (final / "already.bin").write_bytes(b"existing")
    scope = directory_merge.MergeScope(str(source), str(final), str(source.parent), str(final.parent), ())
    remote = SystemFile("split", 16, True)
    remote.add_child(SystemFile("selected.bin", 8))
    remote.add_child(SystemFile("already.bin", 8))
    return source, final, scope, StagingArtifactScope(str(source.parent), str(source), remote)


@pytest.mark.parametrize("change", ["stage", "final", "stage-leaf", "final-leaf", "mount"])
def test_flat_merge_preflight_rejects_late_namespace_changes(flat_merge, monkeypatch, change):
    source, final, scope, artifacts = flat_merge
    witness = directory_merge.read_merge_preflight(scope, artifacts, lambda: False)
    assert witness is not None and witness.is_current()
    assert tuple(entry.name for entry in witness.root.children) == ("selected.bin",)
    if change in ("stage", "final"):
        root = source if change == "stage" else final
        root.rename(root.with_name("old-split"))
        root.mkdir()
        assert not witness.root.same_directories()
    elif change == "stage-leaf":
        replacement = source.parent / "replacement"
        replacement.write_bytes(b"replacement")
        replacement.replace(source / "selected.bin")
    elif change == "final-leaf":
        (final / "selected.bin").write_bytes(b"do not replace")
    else:
        mounts = directory_merge.linux_mountinfo_roots()
        device = source.stat().st_dev
        monkeypatch.setattr(directory_merge, "linux_mountinfo_roots", lambda: [
            *mounts, (f"{os.major(device)}:{os.minor(device)}", "/other", str(source / "selected.bin")),
        ])
    assert not witness.is_current()


@pytest.mark.parametrize("kind", ["stage-link", "final-link", "directory", "collision", "private-claim", "limit"])
def test_flat_merge_preflight_leaves_other_shapes_to_existing_route(flat_merge, monkeypatch, kind):
    source, final, scope, artifacts = flat_merge
    if kind == "stage-link":
        (source / "late").symlink_to(final / "already.bin")
    elif kind == "final-link":
        (final / "late").symlink_to(source / "selected.bin")
    elif kind == "directory":
        (source / "child").mkdir()
    elif kind == "collision":
        (final / "selected.bin").write_bytes(b"other")
    elif kind == "private-claim":
        (source / (".seedsync-retire-" + "0" * 48)).touch()
    elif kind == "limit":
        monkeypatch.setattr(directory_merge, "_MAX_REUSED_NAMES", 1)
        (source / "another.bin").touch()
    assert directory_merge.read_merge_preflight(scope, artifacts, lambda: False) is None


def test_flat_merge_checks_temporary_stage_names_and_preserves_real_lftp_payload(flat_merge):
    source, _, scope, artifacts = flat_merge
    temporary = source / "selected.bin.lftp"
    temporary.write_bytes(b"bytes")
    with pytest.raises(StagingArtifactBlocked):
        directory_merge.read_merge_preflight(scope, artifacts, lambda: False)
    artifacts.remote.add_child(SystemFile(temporary.name, 5))
    witness = directory_merge.read_merge_preflight(scope, artifacts, lambda: False)
    assert witness is not None and tuple(entry.name for entry in witness.root.children) == ("selected.bin", temporary.name)


def _merge(*, defer_sync=False, resume=None, compare=None, required=None, publish_leaf=placement_publication.publish_staging_no_replace):
    collisions = CollisionWork(lambda: None, getLogger(__name__))
    return directory_merge.DirectoryMerge(
        "pair", None, getLogger(__name__), publish_leaf, collisions,
        claim_leaf=compare, required_sources=required, defer_sync=defer_sync, resume=resume, claim_limit=128,
    )


def test_nested_merge_preserves_collision_and_publishes_missing_leaf(flat_merge):
    source, final, _, _ = flat_merge
    (source / "nested").mkdir()
    (final / "nested").mkdir()
    (source / "nested" / "blocked").write_bytes(b"stage")
    (final / "nested" / "blocked").write_bytes(b"existing Final bytes")
    (source / "nested" / "missing").write_bytes(b"new leaf")
    identity = (source / "nested" / "missing").stat().st_ino

    assert _merge().run(str(source), str(final)) is directory_merge.MoveFromStagingResult.CONFLICT
    assert (source / "nested" / "blocked").read_bytes() == b"stage"
    assert (final / "nested" / "blocked").read_bytes() == b"existing Final bytes"
    published = final / "nested" / "missing"
    assert published.stat().st_ino == identity and published.read_bytes() == b"new leaf"
    assert (final / "selected.bin").read_bytes() == b"selected"
    assert (final / "already.bin").read_bytes() == b"existing"


def test_nested_durability_returns_exact_resume_suffix(flat_merge):
    source, final, _, _ = flat_merge
    nested, nested_final = source / "a-nested", final / "a-nested"
    nested.mkdir()
    nested_final.mkdir()
    (nested / "only").write_bytes(b"publish this first")

    pending = _merge(defer_sync=True).run(str(source), str(final))
    assert isinstance(pending, placement_publication.MergedDirectorySync)
    assert pending.source == str(nested) and pending.final == str(nested_final)
    assert pending.remaining_children == ((str(source), ("selected.bin",)),)
    assert pending.is_current()
    assert (nested_final / "only").read_bytes() == b"publish this first"
    assert not (final / "selected.bin").exists()
    pending.sync()

    resumed = _merge(resume=dict(pending.remaining_children)).run(str(source), str(final))
    assert resumed is directory_merge.MoveFromStagingResult.COMPLETED
    assert not source.exists()
    assert (final / "selected.bin").read_bytes() == b"selected"


def test_required_collision_cannot_complete_after_leaf_disappears(flat_merge):
    source, final, _, _ = flat_merge
    staged = source / "selected.bin"
    conflicting = final / staged.name
    conflicting.write_bytes(staged.read_bytes())
    saved = staged.stat()
    os.utime(conflicting, ns=(saved.st_atime_ns, saved.st_mtime_ns))
    required = {str(staged)}

    def parked(src, dst, source_info, final_info):
        assert (src, dst) == (str(staged), str(conflicting))
        assert (source_info.st_ino, final_info.st_ino) == (saved.st_ino, conflicting.stat().st_ino)
        return True

    assert _merge(compare=parked, required=required).run(str(source), str(final)) is directory_merge.MoveFromStagingResult.DEFERRED
    staged.unlink()
    assert _merge(required=required).run(str(source), str(final)) is directory_merge.MoveFromStagingResult.CONFLICT
    assert source.is_dir() and conflicting.read_bytes() == b"selected"


def _planned_merge(scope, artifacts, *, stopped=None):
    proof = directory_merge.read_merge_preflight(scope, artifacts, lambda: False)
    assert proof is not None
    namespace = None

    def bind(current):
        nonlocal namespace
        namespace = current

    def publish(operation):
        if namespace is None or not namespace():
            return False
        operation()
        return True

    class Boundary:
        publish_no_replace = staticmethod(publish)

    def publish_leaf(source, final):
        placement_publication.publish_staging_no_replace(source, final, automatic_move_boundary=Boundary())

    return _merge(publish_leaf=publish_leaf), directory_merge.MergeCommit(proof, bind, publish, stopped)


def test_planned_nested_merge_partially_commits_and_replans_after_late_in_place_change(flat_merge, monkeypatch):
    source, final, scope, artifacts = flat_merge
    for root in (source, final):
        (root / "z-nested").mkdir()
    sibling = source / "selected.bin"
    nested = source / "z-nested" / "payload"
    nested.write_bytes(b"first staged content")
    sibling_identity, nested_identity = sibling.stat(), nested.stat()

    merge, preflight = _planned_merge(scope, artifacts)
    nested.write_bytes(b"later staged content")
    os.utime(nested, ns=(nested_identity.st_atime_ns, nested_identity.st_mtime_ns))
    assert preflight.proof.is_current()

    def forbid_read(*args, **kwargs):
        pytest.fail("planned publication repeated a recursive namespace read")

    with monkeypatch.context() as context:
        context.setattr(os, "scandir", forbid_read)
        with pytest.raises(placement_publication.MovePublicationDeferred):
            merge.run(str(source), str(final), planned=preflight)
    assert not sibling.exists() and os.path.samestat((final / sibling.name).stat(), sibling_identity)
    assert os.path.samestat(nested.stat(), nested_identity)
    assert not (final / "z-nested" / "payload").exists()

    merge, preflight = _planned_merge(scope, artifacts)
    with monkeypatch.context() as context:
        context.setattr(os, "scandir", forbid_read)
        assert merge.run(str(source), str(final), planned=preflight) is directory_merge.MoveFromStagingResult.COMPLETED
    assert not source.exists()
    published = final / "z-nested" / "payload"
    assert published.read_bytes() == b"later staged content" and os.path.samestat(published.stat(), nested_identity)


def test_planned_merge_keeps_an_lftp_suffixed_payload_beside_its_plain_name(flat_merge):
    source, final, scope, artifacts = flat_merge
    payload = source / "selected.bin.lftp"
    payload.write_bytes(b"real remote payload")
    artifacts.remote.add_child(SystemFile(payload.name, payload.stat().st_size))
    merge, preflight = _planned_merge(scope, artifacts)

    assert merge.run(str(source), str(final), planned=preflight) is directory_merge.MoveFromStagingResult.COMPLETED
    assert (final / "selected.bin").read_bytes() == b"selected"
    assert (final / payload.name).read_bytes() == b"real remote payload"


def test_changed_lftp_payload_does_not_authorize_its_plain_sibling(flat_merge):
    source, final, scope, artifacts = flat_merge
    payload = source / "selected.bin.lftp"
    payload.write_bytes(b"known")
    artifacts.remote.add_child(SystemFile(payload.name, payload.stat().st_size))
    merge, preflight = _planned_merge(scope, artifacts)
    payload.write_bytes(b"new transfer")
    assert preflight.proof.is_current()
    with pytest.raises(placement_publication.MovePublicationDeferred):
        merge.run(str(source), str(final), planned=preflight)
    assert (source / "selected.bin").read_bytes() == b"selected"
    assert not (final / "selected.bin").exists()
    assert payload.read_bytes() == b"new transfer"


def test_native_plan_keeps_exact_sibling_after_one_durable_leaf_and_revokes_on_overlap(flat_merge):
    source, final, scope, artifacts = flat_merge
    nested = source / "nested"
    nested.mkdir()
    (final / nested.name).mkdir()
    sibling = nested / "leaf.bin"
    sibling.write_bytes(b"second Stage leaf")
    proof = directory_merge.read_merge_preflight(scope, artifacts, lambda: False)
    assert proof is not None
    plan = proof.native_plan(lambda: True)
    assert plan is not None
    recovery = NativeChildRecovery()
    assert recovery.admit_merge_plan("pair", plan)

    os.rename(sibling, final / nested.name / sibling.name)
    recovery.finish_merge_plan("pair", plan, durable_leaf="nested/leaf.bin")
    assert recovery.merge_plan("pair", "split") is plan
    assert tuple(plan.remaining) == ("selected.bin",)
    assert plan.remaining["selected.bin"].can_rename()
    recovery.revoke_merge_plans('["other-pair","split/selected.bin"]')
    assert recovery.owns_merge_plan("pair", plan)
    recovery.revoke_merge_plans('["pair","split/selected.bin"]')
    assert recovery.merge_plan("pair", "split") is None


def test_planned_native_cleanup_preserves_another_custodian_and_syncs_the_retained_stage_parent(flat_merge):
    source, final, scope, artifacts = flat_merge
    for root in (source, final):
        (root / "nested").mkdir()
    nested = source / "nested" / "nested.bin"
    nested.write_bytes(b"already durable")
    proof = directory_merge.read_merge_preflight(scope, artifacts, lambda: False)
    assert proof is not None
    plan = proof.native_plan(lambda: True)
    assert plan is not None
    child = plan.remaining["nested/nested.bin"]
    os.rename(nested, final / "nested" / "nested.bin")

    sync = child.remove_empty_stage_parents(lambda stage, _: stage == str(source))

    assert sync is not None and sync.source == str(source / "nested")
    sync.sync_stage_parent()
    assert not nested.parent.exists()
    assert (source / "selected.bin").read_bytes() == b"selected"
    assert (final / "nested" / "nested.bin").read_bytes() == b"already durable"


def test_planned_fallback_preserves_the_exact_persisted_child_stop(flat_merge):
    source, final, scope, artifacts = flat_merge
    leaf = source / "selected.bin"
    identity = leaf.stat()
    merge, preflight = _planned_merge(scope, artifacts, stopped=lambda path: path == "split/selected.bin")

    with pytest.raises(placement_publication.MovePublicationDeferred):
        merge.run(str(source), str(final), planned=preflight)

    assert os.path.samestat(leaf.stat(), identity)
    assert not (final / leaf.name).exists()


def test_merge_leaf_rejoins_equal_refreshed_source_and_rejects_replaced_authority(flat_merge):
    source, _, scope, artifacts = flat_merge
    proof = directory_merge.read_merge_preflight(scope, artifacts, lambda: False)
    assert proof is not None
    current = [True]
    plan = proof.native_plan(lambda: current[0])
    assert plan is not None
    offer = child_placement.MergeLeafOffer(plan, plan.remaining["selected.bin"])
    recovery = NativeChildRecovery()
    assert recovery.admit_merge_plan("pair", plan)
    physical = (source / "selected.bin").stat()
    identity = physical.st_size, physical.st_mtime_ns // 1_000_000_000
    builder = ModelBuilder()

    def list_remote(size):
        root = SystemFile("split", size, is_dir=True)
        root.path_pair_id = "pair"
        root.add_child(SystemFile("selected.bin", size, mtime_ns=physical.st_mtime_ns))
        builder.set_remote_files([root])

    def read_remote():
        return builder.get_remote_resume_source_identity("split/selected.bin", "pair")

    list_remote(identity[0])
    earlier = child_placement.ChildPlacementSource(identity, (2, 4), 5)
    expected = offer.source(earlier)
    assert expected is not None and earlier.filesystem_identity is None
    assert expected.filesystem_identity is not None
    assert offer.can_publish(recovery, "pair", expected, read_remote, lambda _: False)
    current[0] = False
    assert not offer.can_publish(recovery, "pair", expected, read_remote, lambda _: False)
    current[0] = True
    assert offer.can_publish(recovery, "pair", expected, read_remote, lambda _: False)
    list_remote(identity[0])
    assert offer.can_publish(recovery, "pair", expected, read_remote, lambda _: False)
    list_remote(identity[0] + 1)
    assert not offer.can_publish(recovery, "pair", expected, read_remote, lambda _: False)
    list_remote(identity[0])
    assert not offer.can_publish(recovery, "pair", expected, read_remote, lambda path: path == "split/selected.bin")
    assert offer.source(child_placement.ChildPlacementSource(identity, (2, 4), 5, (1, 2))) is None
    recovery.revoke_merge_plans('["pair","split/selected.bin"]')
    assert not offer.can_publish(recovery, "pair", expected, read_remote, lambda _: False)
