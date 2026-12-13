import os
import sys
from logging import getLogger

import pytest

from controller import directory_merge, placement_publication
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
    scope = directory_merge.FlatMergeScope(str(source), str(final), str(source.parent), str(final.parent), ())
    remote = SystemFile("split", 16, True)
    remote.add_child(SystemFile("selected.bin", 8))
    remote.add_child(SystemFile("already.bin", 8))
    return source, final, scope, StagingArtifactScope(str(source.parent), str(source), remote)


@pytest.mark.parametrize("change", ["stage", "final", "stage-leaf", "final-leaf", "mount"])
def test_flat_merge_preflight_rejects_late_namespace_changes(flat_merge, monkeypatch, change):
    source, final, scope, artifacts = flat_merge
    witness = directory_merge.read_flat_merge_preflight(scope, artifacts, lambda: False)
    assert witness is not None and witness.is_current()
    assert witness.children == ("selected.bin",)
    if change in ("stage", "final"):
        root = source if change == "stage" else final
        root.rename(root.with_name("old-split"))
        root.mkdir()
        assert not witness.parents_are_current()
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
    assert directory_merge.read_flat_merge_preflight(scope, artifacts, lambda: False) is None


def test_flat_merge_checks_temporary_stage_names_and_preserves_real_lftp_payload(flat_merge):
    source, _, scope, artifacts = flat_merge
    temporary = source / "selected.bin.lftp"
    temporary.write_bytes(b"bytes")
    with pytest.raises(StagingArtifactBlocked):
        directory_merge.read_flat_merge_preflight(scope, artifacts, lambda: False)
    artifacts.remote.add_child(SystemFile(temporary.name, 5))
    witness = directory_merge.read_flat_merge_preflight(scope, artifacts, lambda: False)
    assert witness is not None and witness.children == ("selected.bin", temporary.name)


def _merge(*, defer_sync=False, resume=None, compare=None, required=None):
    def unexpected_collision(*args):
        pytest.fail("unexpected collision claim")

    return directory_merge.DirectoryMerge(
        "pair", None, getLogger(__name__), placement_publication.publish_staging_no_replace,
        directory_merge.MergeCollisions(lambda: None, lambda *_: directory_merge.ClaimSettlement(None),
                                        compare or unexpected_collision, lambda: True, lambda: True),
        required_sources=required, defer_sync=defer_sync, resume=resume, claim_limit=128,
    )


def test_nested_merge_preserves_collision_and_publishes_missing_leaf(flat_merge):
    source, final, _, _ = flat_merge
    (source / "nested").mkdir()
    (final / "nested").mkdir()
    (source / "nested" / "blocked").write_bytes(b"stage")
    (final / "nested" / "blocked").write_bytes(b"existing Final bytes")
    (source / "nested" / "missing").write_bytes(b"new leaf")
    identity = (source / "nested" / "missing").stat().st_ino

    assert _merge().run(str(source), str(final)) is directory_merge.MergeResult.CONFLICT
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
    assert resumed is directory_merge.MergeResult.COMPLETED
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
        return directory_merge.CollisionAction.PARKED

    assert _merge(compare=parked, required=required).run(str(source), str(final)) is directory_merge.MergeResult.DEFERRED
    staged.unlink()
    assert _merge(required=required).run(str(source), str(final)) is directory_merge.MergeResult.CONFLICT
    assert source.is_dir() and conflicting.read_bytes() == b"selected"
