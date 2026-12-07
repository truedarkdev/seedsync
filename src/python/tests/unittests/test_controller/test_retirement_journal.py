from pathlib import Path
import os

import pytest

from controller import retirement_journal as journal


def test_keyed_and_source_local_markers_keep_distinct_namespaces(tmp_path):
    settings = tmp_path / "settings" / "config.ini"
    settings.parent.mkdir()
    source = tmp_path / "stage" / "release"
    first = Path(journal.marker_path(str(settings), '["a", "release"]', str(source)))
    second = Path(journal.marker_path(str(settings), '["b", "release"]', str(source)))
    legacy = Path(journal.marker_path(None, '["a", "release"]', str(source)))

    assert first.parent == second.parent == settings.parent
    assert first != second
    assert legacy == Path(journal.source_marker_path(str(source)))
    assert legacy.parent == source.parent
    first.touch()
    second.touch()
    assert journal.names(str(settings)) == {first.name, second.name}
    assert journal.names(str(settings), max_entries=1) is None


@pytest.mark.skipif(os.name != "posix", reason="requires native rename and symlink metadata")
@pytest.mark.parametrize("kind", ["directory", "regular", "symlink"])
def test_source_witness_matches_exact_and_rename_safe_snapshots(tmp_path, kind):
    source, claim = tmp_path / "source", tmp_path / "claim"
    if kind == "directory":
        nested = source / "nested"
        nested.mkdir(parents=True)
        (nested / "payload").write_bytes(b"complete")
        (source / "link").symlink_to("nested/payload")
    elif kind == "regular":
        source.write_bytes(b"complete")
    else:
        source.symlink_to("missing")

    witness = journal.source_tree_witness(str(source))
    assert os.path.samestat(witness.root_stat, source.lstat())
    assert witness.snapshot == journal.source_tree_snapshot(str(source))
    assert witness.claim_snapshot == journal.source_tree_snapshot(str(source), ignore_root_ctime=True)
    assert witness.snapshot != witness.claim_snapshot

    source.rename(claim)
    assert witness.claim_snapshot == journal.source_tree_snapshot(str(claim), ignore_root_ctime=True)
    if kind == "directory":
        (claim / "nested/payload").write_bytes(b"changed size")
        assert witness.claim_snapshot != journal.source_tree_snapshot(str(claim), ignore_root_ctime=True)


@pytest.mark.skipif(os.name != "posix", reason="requires durable directory entries")
def test_directory_recovery_keeps_payload_until_only_owned_directories_remain(tmp_path):
    staging, final = tmp_path / "stage", tmp_path / "final"
    source, destination = staging / "item", final / "item"
    source.mkdir(parents=True)
    destination.mkdir(parents=True)
    (source / "payload").write_bytes(b"fixture")
    (destination / "payload").write_bytes(b"fixture")
    claim = staging / (".seedsync-retire-" + "a" * 48)
    roots = (str(staging), str(final))
    authority = journal.roots_proof(str(source), str(destination), roots)
    marker, record = journal.plan_copy_claim(
        str(source), str(destination), str(claim), source.stat().st_mode,
        journal.source_tree_snapshot(str(source), ignore_root_ctime=True), None, None, roots, authority,
    )
    source.rename(claim)
    journal.admit_copy_deletion(str(source), str(destination), marker, record, roots)
    checked = []

    def recover():
        return journal.recover(
            str(source), str(destination), marker, retirement_roots=roots,
            require_owned_directory=checked.append,
        )

    assert recover() is False
    assert (claim / "payload").read_bytes() == b"fixture"
    assert journal.read(marker)["phase"] == "deleting"

    (claim / "payload").unlink()
    assert recover() is True
    assert checked == [str(claim), str(claim)]
    assert not claim.exists()
    assert (destination / "payload").read_bytes() == b"fixture"
    assert journal.read(marker)["phase"] == "settled"
