import os
import sys

import pytest

from controller import directory_merge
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
