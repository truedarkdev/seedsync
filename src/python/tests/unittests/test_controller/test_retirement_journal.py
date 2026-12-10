import errno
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


@pytest.mark.skipif(os.name != "posix", reason="requires native hardlink and symlink metadata")
def test_regular_retirement_matches_durable_snapshot_from_one_nofollow_read(tmp_path, monkeypatch):
    source, alias, link = (tmp_path / name for name in ("source", "alias", "link"))
    source.write_bytes(b"complete")
    identity = journal.path_identity(str(source))
    witness = journal.source_tree_snapshot(str(source), ignore_root_ctime=True).hex()
    os.link(source, alias)
    link.symlink_to(source)

    lstat = os.lstat
    reads = []

    def observe_lstat(path, *args, **kwargs):
        if path == str(alias):
            reads.append(path)
        return lstat(path, *args, **kwargs)

    with monkeypatch.context() as observe:
        observe.setattr(os, "lstat", observe_lstat)
        assert journal._regular_matches(str(alias), identity, witness)
    assert reads == [str(alias)]
    with pytest.raises(OSError) as error:
        journal._regular_matches(str(link), identity, witness)
    assert error.value.errno == errno.EAGAIN
    alias.write_bytes(b"changed size")
    assert not journal._regular_matches(str(alias), identity, witness)


@pytest.mark.skipif(os.name != "posix", reason="requires durable directory entries")
def test_legacy_cleanup_inventories_stage_once_and_reads_config_only_for_candidates(tmp_path, monkeypatch):
    staging, final, config = (tmp_path / name for name in ("stage", "final", "config"))
    for root in (staging, final, config):
        root.mkdir()
    scandir = os.scandir
    scanned = []

    def observe_scan(path):
        scanned.append(Path(path))
        return scandir(path)

    monkeypatch.setattr(journal.os, "scandir", observe_scan)
    settings = str(config / "settings.cfg")
    synced = []

    def cleanup():
        return list(journal.cleanup_empty_legacy_claims(
            settings, str(staging), scan_limit=128, tree_limit=1024, contains_mount=lambda _: False,
            sync_parent=synced.append,
        ))

    assert cleanup() == []
    assert scanned == [staging]
    legacy, foreign, nonempty, sidecar = (staging / (".seedsync-retire-" + token) for token in
                                          ("a" * 48, "foreign", "b" * 48, "c" * 48))
    for root in (legacy, foreign, nonempty, sidecar):
        root.mkdir()
    (legacy / "empty").mkdir()
    (nonempty / "payload").write_bytes(b"complete")
    sidecar.with_suffix(".json").write_bytes(b"reserved sidecar")

    owners = []
    roots = (str(staging), str(final))
    for name, token in (("keyed", "d"), ("source-local", "e")):
        source, destination = staging / name, final / name
        source.mkdir()
        destination.mkdir()
        owner = staging / (".seedsync-retire-" + token * 48)
        marker = journal.marker_path(settings, name, str(source)) if name == "keyed" else None
        journal.plan_copy_claim(
            str(source), str(destination), str(owner), source.stat().st_mode, None,
            marker, None, roots, journal.roots_proof(str(source), str(destination), roots),
        )
        source.rename(owner)
        owners.append(owner)

    scanned.clear()
    results = {Path(result.path): result.reason for result in cleanup()}
    assert results == {legacy: "empty_tree", nonempty: "nonempty", sidecar: "sidecar"}
    assert scanned.count(staging) == scanned.count(config) == 1
    assert synced == [str(staging)]
    assert not legacy.exists() and all(path.is_dir() for path in (foreign, nonempty, sidecar, *owners))
    assert (nonempty / "payload").read_bytes() == b"complete"


def test_legacy_cleanup_retains_replaced_empty_directory(tmp_path):
    claim = tmp_path / (".seedsync-retire-" + "a" * 48)
    member = claim / "member"
    member.mkdir(parents=True)
    replacement = tmp_path / "replacement"
    replacement.mkdir()
    original = tmp_path / "original"
    checks = 0

    def change_after_inventory(path):
        nonlocal checks
        if Path(path) == claim:
            checks += 1
            if checks == 2:
                member.rename(original)
                replacement.rename(member)
        return False

    result, = journal.cleanup_empty_legacy_claims(
        None, str(tmp_path), scan_limit=128, tree_limit=1024, contains_mount=change_after_inventory,
        sync_parent=lambda _: pytest.fail("a substituted tree must be retained"),
    )
    assert (result.outcome, result.reason) == ("retained", "race")
    assert member.is_dir() and original.is_dir()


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
