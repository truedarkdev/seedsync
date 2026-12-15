import os
from unittest.mock import Mock, patch

import pytest

from controller import ModelBuilder
from controller.placement_artifacts import (
    StagingArtifactBlocked, StagingArtifactScope, source_has_artifact, staging_artifacts_present,
)
from controller.placement_manifest import publication_tree_manifest
from controller.scan import LocalScanner
from controller.stage_publication import StagePublication


@pytest.mark.parametrize("suffix", [".lftp", ".lftp-pget-status", ".lftp.lftp-pget-status"])
def test_staging_companions_are_scoped_to_the_exact_leaf(tmp_path, suffix):
    source = str(tmp_path / "payload")
    (tmp_path / "payload").touch()
    assert staging_artifacts_present(source, include_source=True)
    (tmp_path / ("peer" + suffix)).touch()
    assert not staging_artifacts_present(source)
    (tmp_path / ("payload" + suffix)).touch()
    assert staging_artifacts_present(source)


def test_unreadable_checkpoint_is_not_absence():
    with patch("controller.placement_artifacts.os.lstat", side_effect=PermissionError()):
        assert staging_artifacts_present("selected")
        assert staging_artifacts_present("selected", include_source=True)


def test_directory_uses_remote_names_for_suffixes_but_never_follows_links(tmp_path):
    root = tmp_path / "folder"
    child = root / "nested"
    child.mkdir(parents=True)
    (child / "notes.lftp").touch()
    names = {"nested/notes", "nested/notes.lftp"}
    assert not source_has_artifact(str(tmp_path), str(root), names.__contains__)
    names.remove("nested/notes.lftp")
    assert source_has_artifact(str(tmp_path), str(root), names.__contains__)
    (child / "loop").symlink_to(root, target_is_directory=True)
    assert source_has_artifact(str(tmp_path), str(root), Mock(return_value=True))


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX raw byte filenames")
@pytest.mark.parametrize(("names", "blocked"), [
    (("leaf\udcff.bin",), True),
    (("leaf\udcff.bin", "leaf\ufffd.bin"), True),
    (("leaf\ufffd.bin",), True),
    (("leaf\ufffd.bin.lftp",), False),
    (("leaf\udcff.bin.lftp",), True),
    (("peer.bin",), False),
], ids=["lossy-stem", "duplicate-stem", "literal-stem", "literal-suffix", "lossy-suffix", "absent-stem"])
def test_scanned_stem_ambiguity_is_not_artifact_absence(tmp_path, names, blocked):
    remote, stage, final = (tmp_path / name for name in ("remote", "stage", "final"))
    for root in (remote, stage, final):
        (root / "bundle" / "nested").mkdir(parents=True)
    for name in names:
        (remote / "bundle" / "nested" / name).write_bytes(b"synthetic remote file")
    stage_source, final_source = stage / "bundle", final / "bundle"
    payload = stage_source / "nested" / "leaf\ufffd.bin.lftp"
    payload.write_bytes(b"unfinished")
    builder = ModelBuilder()
    builder.set_remote_files(LocalScanner(str(remote), use_temp_file=False).scan())

    candidate = StagePublication(
        "bundle", None, tuple(map(str, (stage, final, stage_source, final_source))), None, Mock(), Mock(),
    )
    assert candidate._admissible_stage(builder) is not blocked
    assert candidate.report.warn.called is blocked
    scope = StagingArtifactScope(str(stage), str(stage_source), builder.get_remote_source_root("bundle"))
    manifest = publication_tree_manifest(str(stage_source))
    paths = [entry[0] for entry in manifest if entry[0].endswith(".lftp")]
    assert paths == [os.path.join(".", "nested", payload.name)]
    assert scope.is_artifact(paths[0]) is blocked
    assert scope.is_artifact("./nested/../nested/" + payload.name)
    if blocked:
        with pytest.raises(StagingArtifactBlocked):
            scope.check_entry(str(payload), payload.stat(), str(stage))
    else:
        scope.check_entry(str(payload), payload.stat(), str(stage))
    assert payload.read_bytes() == b"unfinished"
    assert not (final_source / "nested" / payload.name).exists()
