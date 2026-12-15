import os
from pathlib import Path
import shlex
import subprocess
import sys
from unittest.mock import patch

import pytest

import scan_fs
from controller import ModelBuilder
from controller.scan import LocalScanner, MultiPathLocalScanner, MultiPathRemoteScanner, RemoteScanner
from system import SystemFile


_LITERAL = "literal\ufffd"
_LOSSY = "lossy\ufffd"
_COMPOSED = "caf\u00e9"
_DECOMPOSED = "cafe\u0301"


def _write_names(root):
    root.mkdir()
    folder = root / "bundle"
    folder.mkdir()
    for name in (_LITERAL, _COMPOSED, _DECOMPOSED):
        (folder / name).write_bytes(b"payload")
    (folder / _LOSSY).with_name("lossy\udcff").write_bytes(b"payload")
    return folder


def _scan_remote(root, *, framed):
    script = Path(scan_fs.__file__).resolve()
    with patch("controller.scan.remote_scanner.Sshcp") as transport:
        ssh = transport.return_value

        def run_scan(command):
            args = shlex.split(command)
            assert Path(args[0]) == Path(sys.executable)
            assert Path(args[1]) == script
            assert Path(args[-1]) == root
            assert ("--stream" in args) is framed
            return subprocess.check_output(args)

        def stream_scan(command, on_chunk, **kwargs):
            result = run_scan(command)
            for offset in range(0, len(result), 127):
                on_chunk(result[offset:offset + 127])
            return b""

        ssh.shell_stream = stream_scan if framed else None
        ssh.shell.side_effect = run_scan
        scanner = RemoteScanner(
            "host", "user", None, 22, str(root), str(script), str(script),
            remote_python_path=sys.executable, path_pair_id="pair",
        )
        if framed:
            scanner.set_progress_callback(lambda *events: None)
        with patch.object(scanner, "_install_scanfs"):
            return MultiPathRemoteScanner([scanner]).scan()


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX raw byte filenames")
@pytest.mark.parametrize("route", ["local", "remote-full", "remote-framed"])
def test_name_loss_roundtrips_through_the_actual_scan_route(tmp_path, route):
    root = tmp_path / "source"
    _write_names(root)
    if route == "local":
        roots = MultiPathLocalScanner([
            LocalScanner(str(root), path_pair_id="pair", use_temp_file=False),
        ]).scan()
    else:
        roots = _scan_remote(root, framed=route == "remote-framed")
    bundle, = roots
    assert (bundle.name, bundle.path_pair_id, bundle.name_lossy) == ("bundle", "pair", None)
    children = {node.name: node for node in bundle.iter_children()}
    assert children.keys() == {_LITERAL, _LOSSY, _COMPOSED, _DECOMPOSED}
    assert [children[name].name_lossy for name in (_LITERAL, _LOSSY, _COMPOSED, _DECOMPOSED)] == [
        False, True, None, None,
    ]
    assert children[_LOSSY].to_dict()["name_lossy"] is True
    assert children[_LITERAL].to_dict()["name_lossy"] is False
    assert "name_lossy" not in children[_COMPOSED].to_dict()


def test_name_loss_survives_copy_and_changes_fingerprint_with_identical_visible_fields():
    literal = SystemFile(_LITERAL, 7, mtime_ns=1, name_lossy=False)
    lossy = SystemFile(_LITERAL, 7, mtime_ns=1, name_lossy=True)
    saved_literal = literal.to_dict()
    del saved_literal["name_lossy"]
    legacy = SystemFile.from_dict(saved_literal)
    assert legacy.name_lossy is None
    assert ModelBuilder._ModelBuilder__clone_system_file(literal) == SystemFile.from_dict(literal.to_dict()) == literal
    assert not literal.same_entry_metadata(lossy)
    assert not literal.same_entry_metadata(legacy)
    assert len({scan_fs.stream_root_fingerprint(node) for node in (literal, lossy, legacy)}) == 3
    assert scan_fs.stream_root_fingerprint(SystemFile.from_dict(literal.to_dict())) == \
        scan_fs.stream_root_fingerprint(literal)
    assert not ModelBuilder._ModelBuilder__active_root_identity_matches_except_progress(literal, lossy)
    assert not ModelBuilder._ModelBuilder__active_root_identity_matches_except_progress_and_mtime(literal, legacy)
    assert ModelBuilder._ModelBuilder__active_root_identity_matches_except_progress(literal, ModelBuilder._ModelBuilder__clone_system_file(literal))


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX raw byte filenames")
def test_local_staging_merge_preserves_a_lossy_directory_name(tmp_path):
    final = tmp_path / "final"
    staging = tmp_path / "stage"
    final.mkdir()
    staging.mkdir()
    (final / _LITERAL).mkdir()
    (staging / "literal\udcff").mkdir()
    (staging / "literal\udcff" / "payload").write_bytes(b"abc")
    node, = MultiPathLocalScanner([
        LocalScanner(str(final), staging_path=str(staging), path_pair_id="pair", use_temp_file=True),
    ]).scan()
    assert node.name == _LITERAL
    assert node.name_lossy is True
    assert ModelBuilder._ModelBuilder__clone_system_file(node).name_lossy is True


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX raw byte filenames")
@pytest.mark.parametrize("progressive", [False, True])
def test_local_root_aliases_cannot_lose_provenance_by_publication_order(tmp_path, progressive):
    first = tmp_path / "source"
    first.mkdir()
    (first / _LITERAL).mkdir()
    (first / "literal\udcff").mkdir()
    scanner = MultiPathLocalScanner([LocalScanner(str(first), path_pair_id="pair", use_temp_file=False)])
    emitted = []
    if progressive:
        scanner.set_progress_callback(lambda roots, *args: emitted.extend(roots))
    roots = scanner.scan()
    assert [root.name for root in roots] == [_LITERAL, _LITERAL]
    assert all(root.name_lossy is True for root in roots)
    if progressive:
        assert emitted
        assert all(root.name_lossy is True for root in emitted)


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX raw byte filenames")
def test_local_nested_merge_preserves_stage_alias_even_if_the_literal_is_selected(tmp_path):
    final = tmp_path / "final"
    staging = tmp_path / "stage"
    (final / "bundle" / _LITERAL).mkdir(parents=True)
    (staging / "bundle" / "literal\udcff").mkdir(parents=True)
    (staging / "bundle" / _LITERAL).mkdir()
    (staging / "bundle" / _LITERAL / "payload").write_bytes(b"abc")
    bundle, = MultiPathLocalScanner([
        LocalScanner(str(final), staging_path=str(staging), path_pair_id="pair", use_temp_file=True),
    ]).scan()
    directory, = bundle.iter_children()
    assert directory.name == _LITERAL
    assert directory.name_lossy is True


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX raw byte filenames")
def test_full_remote_root_aliases_cannot_lose_provenance_by_publication_order(tmp_path):
    (tmp_path / _LITERAL).mkdir()
    (tmp_path / "literal\udcff").mkdir()
    roots = _scan_remote(tmp_path, framed=False)
    assert [root.name for root in roots] == [_LITERAL, _LITERAL]
    assert all(root.name_lossy is True for root in roots)


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX raw byte filenames")
@pytest.mark.parametrize("stage_directory", [False, True])
def test_local_merge_preserves_a_lossy_collision_behind_the_final_leaf(tmp_path, stage_directory):
    final = tmp_path / "final"
    staging = tmp_path / "stage"
    (final / "bundle").mkdir(parents=True)
    (staging / "bundle").mkdir(parents=True)
    (final / "bundle" / _LITERAL).write_bytes(b"final")
    raw_alias = staging / "bundle" / "literal\udcff"
    if stage_directory:
        raw_alias.mkdir()
    else:
        raw_alias.write_bytes(b"stage")
    bundle, = MultiPathLocalScanner([
        LocalScanner(str(final), staging_path=str(staging), path_pair_id="pair", use_temp_file=True),
    ]).scan()
    entry, = bundle.iter_children()
    assert entry.name == _LITERAL
    assert entry.has_staging_collision
    assert entry.name_lossy is True
