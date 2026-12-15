"""A displayed replacement character need not be the spelling on disk."""

import os

import pytest

from controller import ModelBuilder
from controller.scan import LocalScanner, MultiPathLocalScanner
from model import ModelFile


def _write(parent, name):
    path = os.path.join(os.fsencode(parent), name)
    with open(path, "wb") as stream:
        stream.write(b"abcde")
    stamp = 1_700_000_000_000_000_000
    os.utime(path, ns=(stamp, stamp))


def _scan(tmp_path, remote_names, stage_names):
    remote, stage, final = (tmp_path / name for name in ("remote", "stage", "final"))
    final.mkdir()
    for path, names in ((remote, remote_names), (stage, stage_names)):
        directory = path / "folder"
        directory.mkdir(parents=True)
        for name in names:
            _write(directory, name)
        _write(directory, b"peer.bin")
    builder = ModelBuilder()
    builder.set_remote_files(MultiPathLocalScanner([
        LocalScanner(str(remote), path_pair_id="one", use_temp_file=False),
    ]).scan())
    builder.set_local_files(MultiPathLocalScanner([
        LocalScanner(str(final), staging_path=str(stage), path_pair_id="one", use_temp_file=True),
    ]).scan())
    return builder, ModelFile.build_file_id("folder", "one")


SPELLING = "leaf\ufffd.bin"
LITERAL = SPELLING.encode()
LOSSY = b"leaf\xff.bin"


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX byte filenames")
@pytest.mark.parametrize("names", [(LOSSY,), (LOSSY, LITERAL), (LITERAL, LOSSY)])
@pytest.mark.parametrize("side", ["remote", "stage"])
def test_uncertain_name_never_authorizes_a_stage_match(tmp_path, names, side):
    remote, stage = (names, (LITERAL,)) if side == "remote" else ((LITERAL,), names)
    builder, root = _scan(tmp_path, remote, stage)
    assert builder.get_queue_staging_leaves(root) is None
    assert builder.get_finalizable_staging_leaf_candidates() == ((root, "peer.bin"),)
    assert builder.get_finalizable_staging_leaf_candidate_reason(root, SPELLING) != "match"
    assert not builder.has_verified_complete_staging_remote_identity(root)
    if side == "remote":
        assert builder.get_remote_resume_source_identity("folder/" + SPELLING, "one") is None
        assert builder.get_queue_collision_source_identity(root, SPELLING, frozenset({"one"}))[0] == "unknown"


@pytest.mark.parametrize("name", [SPELLING, "caf\u00e9.bin"])
def test_exact_utf8_names_keep_their_stage_and_resume_proof(tmp_path, name):
    builder, root = _scan(tmp_path, (name.encode(),), (name.encode(),))
    assert {row.relative_path for row in builder.get_queue_staging_leaves(root)} == {name, "peer.bin"}
    assert set(builder.get_finalizable_staging_leaf_candidates()) == {(root, name), (root, "peer.bin")}
    assert builder.get_finalizable_staging_leaf_candidate_reason(root, name) == "match"
    assert builder.has_verified_complete_staging_remote_identity(root)
    assert builder.get_remote_resume_source_identity("folder/" + name, "one") == (5, 1_700_000_000)


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX byte filenames")
@pytest.mark.parametrize("trace", [True, False])
def test_lossy_parent_cannot_exclude_an_exact_child_from_queue(tmp_path, monkeypatch, trace):
    remote, final = tmp_path / "source", tmp_path / "final"
    for path, name in ((remote, "nested\udcff"), (final, "nested\ufffd")):
        folder = path / "folder"
        nested = folder / name
        nested.mkdir(parents=True)
        _write(nested, b"child.bin")
        _write(folder, b"peer.bin")
    builder = ModelBuilder()
    builder.set_remote_files(LocalScanner(str(remote), use_temp_file=False).scan())
    builder.set_local_files(LocalScanner(str(final), use_temp_file=False).scan())
    monkeypatch.setattr(builder._ModelBuilder__render_trace, "lifecycle_enabled", lambda *args: trace)
    assert builder.get_trusted_final_leaf_paths("folder") == ("peer.bin",)
    assert not builder.has_verified_final_folder_identity("folder")
    assert builder.get_remote_resume_source_identity("folder/nested\ufffd/child.bin", None) is None


@pytest.mark.parametrize("order", [(True, False), (False, True), (None, False), (None,)])
def test_collapsed_or_legacy_remote_root_cannot_authorize_resume(order):
    from system import SystemFile

    builder = ModelBuilder()
    builder.set_remote_files([SystemFile(SPELLING, 5, name_lossy=flag, mtime_ns=1) for flag in order])
    assert builder.get_remote_resume_source_identity(SPELLING, None) is None
