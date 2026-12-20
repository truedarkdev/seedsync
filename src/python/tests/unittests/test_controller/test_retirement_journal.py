from dataclasses import replace
import errno
import hashlib
from contextlib import contextmanager
from pathlib import Path
import os

import pytest

from controller import retirement_journal as journal


@pytest.mark.parametrize("budget", ["max_entries", "max_pending_entries"])
def test_retirement_tree_budget_stops_during_wide_directory_enumeration(tmp_path, monkeypatch, budget):
    limit = journal.MAX_COPY_RECOVERY_FINAL_STAMPS
    for index in range(limit + 64):
        (tmp_path / f"child_{index}").touch()
    original = os.scandir
    discovered = 0

    @contextmanager
    def observe_scan(path):
        def count(entries):
            nonlocal discovered
            for entry in entries:
                discovered += 1
                yield entry

        with original(path) as entries:
            yield count(entries)

    observed = []
    with monkeypatch.context() as patch:
        patch.setattr(journal.os, "scandir", observe_scan)
        with pytest.raises(journal._CopyRecoveryTreeLimit):
            journal.source_tree_snapshot(str(tmp_path), observed=observed, **{budget: limit})
    assert discovered == limit + (budget == "max_pending_entries")
    assert [path for path, _ in observed] == [str(tmp_path)]


def test_retirement_tree_snapshot_preserves_sorted_depth_first_digest(tmp_path):
    (tmp_path / "z").touch()
    (tmp_path / "a").mkdir()
    (tmp_path / "a" / "z").touch()
    (tmp_path / "a" / "b").touch()
    (tmp_path / "b").touch()
    relative_paths = (".", "./a", "./a/b", "./a/z", "./b", "./z")
    expected = hashlib.sha256()
    for relative in relative_paths:
        native_relative = relative.replace("/", os.sep)
        expected.update(journal.retirement_entry(native_relative, (tmp_path / relative).lstat(), None))
    path = str(tmp_path)
    assert journal.source_tree_snapshot(path, max_entries=len(relative_paths)) == expected.digest()
    assert journal.source_tree_snapshot(path, max_pending_entries=4) == expected.digest()
    with pytest.raises(journal._CopyRecoveryTreeLimit):
        journal.source_tree_snapshot(path, max_pending_entries=3)
    observed = []
    assert journal.source_tree_snapshot(path, observed=observed, max_observations=len(relative_paths)) == expected.digest()
    assert [os.path.relpath(entry, path) for entry, _ in observed] == [os.path.normpath(name) for name in relative_paths]
    observed = []
    assert journal.source_tree_snapshot(path, observed=observed, max_observations=len(relative_paths) - 1) == expected.digest()
    assert not observed
    assert journal.source_tree_witness(path).snapshot == expected.digest()


def test_worker_final_pages_preserve_the_legacy_digest_across_ancestor_refills(tmp_path):
    folder = tmp_path
    for level in range(4):
        for name in ("a-tail", "m-tail", "z-tail", "é", "中"):
            (folder / name).write_bytes(bytes([level]))
        folder = folder / "a-deep"
        folder.mkdir()
    path = str(tmp_path)
    expected = journal.source_tree_snapshot(path)
    assert journal.source_tree_snapshot(path, max_pending_entries=4, checkpoint=lambda: None) == expected


@pytest.mark.skipif(os.name != "posix", reason="requires native link and byte-name fixtures")
def test_worker_final_pages_keep_native_order_without_following_links(tmp_path, monkeypatch):
    root = tmp_path / "final"
    root.mkdir()
    outside = tmp_path / "different-tree"
    outside.mkdir()
    (outside / "unrelated").touch()
    (root / "b-link").symlink_to(outside, target_is_directory=True)
    for name in ("a", "b", "é", "中"):
        (root / name).touch()
    descriptor = os.open(os.fsencode(root) + b"/byte-\xff", os.O_WRONLY | os.O_CREAT, 0o600)
    os.close(descriptor)
    path = str(root)
    expected = journal.source_tree_snapshot(path)
    scandir = os.scandir
    visited = []

    def observe_scan(directory):
        visited.append(directory)
        return scandir(directory)

    monkeypatch.setattr(journal.os, "scandir", observe_scan)
    assert journal.source_tree_snapshot(path, max_pending_entries=8, checkpoint=lambda: None) == expected
    assert visited == [path]
    visited.clear()
    assert journal.source_tree_snapshot(path, max_pending_entries=2, checkpoint=lambda: None) == expected
    assert visited == [path] * 3


def test_worker_final_refill_refuses_insertion_before_the_cursor(tmp_path, monkeypatch):
    folder = tmp_path / "nested"
    folder.mkdir()
    for index in range(8):
        (folder / f"payload-{index}").touch()
    root = journal.file_stamp(tmp_path.stat())
    record = journal.retirement_entry

    def insert_behind_cursor(relative, *args, **kwargs):
        if relative == os.path.join(".", "nested", "payload-2"):
            (folder / "earlier").touch()
        return record(relative, *args, **kwargs)

    monkeypatch.setattr(journal, "retirement_entry", insert_behind_cursor)
    with pytest.raises(OSError, match="directory changed while paging") as refusal:
        journal.source_tree_snapshot(str(tmp_path), max_pending_entries=3, checkpoint=lambda: None)
    assert refusal.value.errno == errno.EAGAIN and journal.file_stamp(tmp_path.stat()) == root


def test_worker_final_cancellation_is_checked_during_a_wide_page(tmp_path, monkeypatch):
    for index in range(512):
        (tmp_path / f"payload-{index}").touch()
    scandir = os.scandir
    scanned = 0

    @contextmanager
    def observe_scan(path):
        def count(entries):
            nonlocal scanned
            for entry in entries:
                scanned += 1
                yield entry

        with scandir(path) as entries:
            yield count(entries)

    def checkpoint():
        if scanned > 128:
            raise OSError(errno.EAGAIN, "fixture owner cancelled")

    monkeypatch.setattr(journal.os, "scandir", observe_scan)
    with pytest.raises(OSError, match="owner cancelled"):
        journal.source_tree_snapshot(str(tmp_path), max_pending_entries=16, checkpoint=checkpoint)
    assert scanned == 129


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


@pytest.mark.skipif(not Path("/proc/self/mountinfo").is_file(), reason="requires native Linux retirement")
@pytest.mark.parametrize("directory", [False, True])
def test_native_noop_recovery_checks_the_unchanged_source_roots_once(tmp_path, monkeypatch, directory):
    stage, final = tmp_path / "stage", tmp_path / "final"
    stage.mkdir()
    final.mkdir()
    source, destination = stage / "fixture", final / "fixture"
    if directory:
        source.mkdir()
        (source / "file.bin").write_bytes(b"fixture data")
    else:
        source.write_bytes(b"fixture data")
    original = source.stat()
    marker = tmp_path / journal.native_marker_name('["pair","root"]', '["pair","fixture"]')
    roots = str(stage), str(final)
    binding = journal.NativeRenameBinding(str(marker), ["fixture"], str(source), str(destination), roots,
                                          directory=directory)
    digest = journal.source_tree_snapshot(str(source), ignore_root_ctime=True).hex() if directory else None
    prepared = binding.prepare(original, directory_digest=digest)
    assert prepared.record is not None and marker.exists()
    calls = []
    roots_proof = journal.roots_proof

    def observe(*args):
        calls.append(args)
        return roots_proof(*args)

    monkeypatch.setattr(journal, "roots_proof", observe)
    assert binding.settle_pending() is None
    assert calls == [(str(source), str(destination), roots)]
    assert not marker.exists() and not destination.exists()
    assert os.path.samestat(original, source.stat())


@pytest.mark.skipif(not Path("/proc/self/mountinfo").is_file(), reason="requires native Linux retirement")
@pytest.mark.parametrize("change", [None, "successor", "parent"])
def test_native_marker_sync_resumes_only_in_the_proved_directory(tmp_path, monkeypatch, change):
    config, stage, final = (tmp_path / name for name in ("config", "stage", "final"))
    for directory in (config, stage, final):
        directory.mkdir()
    source, destination = stage / "fixture.bin", final / "fixture.bin"
    source.write_bytes(b"fixture data")
    original = source.stat()
    marker = config / journal.native_marker_name('["pair","root"]', '["pair","root/fixture.bin"]')
    binding = journal.NativeRenameBinding(str(marker), ["fixture"], str(source), str(destination), (str(stage), str(final)))
    binding.prepare(original)
    source.rename(destination)
    receipt = binding.settle_pending()
    assert isinstance(receipt, journal.NativeRenameReceipt)

    def rejected_sync(path, **kwargs):
        assert path == str(config) and not marker.exists()
        raise OSError(errno.EIO, "post-unlink journal sync failure")

    with monkeypatch.context() as failed:
        failed.setattr(journal, "sync_directory", rejected_sync)
        with pytest.raises(journal.NativeMarkerSyncError) as captured:
            binding.handoff(receipt)
    assert captured.value.errno == errno.EIO
    assert not marker.exists()
    pending = captured.value.pending
    if change == "successor":
        journal.write(str(marker), receipt.record)
        successor = marker.stat()
        with pytest.raises(OSError) as refusal:
            pending.sync()
        assert refusal.value.errno == errno.EAGAIN
        assert journal.read(str(marker)) == receipt.record and os.path.samestat(successor, marker.stat())
    elif change == "parent":
        config.rename(tmp_path / "retained-config")
        config.mkdir()
        with pytest.raises(OSError) as refusal:
            pending.sync()
        assert refusal.value.errno == errno.ESTALE
        assert not marker.exists()
    else:
        pending.sync()
        assert not marker.exists()
    assert not source.exists() and os.path.samestat(original, destination.stat())
    assert destination.read_bytes() == b"fixture data"


@pytest.mark.skipif(not Path("/proc/self/mountinfo").is_file(), reason="requires native Linux directory retirement")
@pytest.mark.parametrize("change", [None, "before-handoff", "late-metadata", "late-name", "late-mount", "other-marker"])
def test_native_directory_retires_only_after_publication_is_accepted(tmp_path, monkeypatch, change):
    settings, stage, final = (tmp_path / name for name in ("config", "stage", "final"))
    for path in (settings, stage, final):
        path.mkdir()
    source, destination = stage / "folder", final / "folder"
    source.mkdir()
    leaf = source / "nested" / "file.bin"
    leaf.parent.mkdir()
    leaves = [leaf, *(leaf.parent / f"part-{index}.bin" for index in range(31))]
    for payload in leaves:
        payload.write_bytes(b"fixture data")
    root_stat, leaf_stat = source.stat(), leaf.stat()
    file_id = '["pair-a","folder"]'
    marker = settings / journal.native_marker_name(file_id, file_id)
    binding = journal.NativeRenameBinding(
        str(marker), [file_id], str(source), str(destination), (str(stage), str(final)), directory=True,
    )
    digest = journal.source_tree_snapshot(str(source), ignore_root_ctime=True).hex()
    prepared = binding.prepare(root_stat, directory_digest=digest)
    assert prepared.record["version"] == 5 and prepared.record["phase"] == "intent"
    assert journal.read(str(marker)) == prepared.record
    source.rename(destination)
    final_leaf = destination / leaf.relative_to(source)
    final_leaves = {str(destination / staged.relative_to(source)) for staged in leaves}
    enumerate_directory, stat_path = os.scandir, os.lstat
    inventories = []
    late_change = change in ("late-metadata", "late-name", "late-mount")
    directory_stat = final_leaf.parent.stat()
    namespace_changed = False
    leaf_stat_reads = 0

    def observe_receipt_stat(path, *, dir_fd=None):
        nonlocal leaf_stat_reads
        if dir_fd is None:
            candidate = os.path.normpath(path)
            if candidate in final_leaves:
                leaf_stat_reads += 1
            if change == "late-name" and namespace_changed and candidate == str(final_leaf.parent):
                # A cached directory attribute must not hide a new entry.
                return directory_stat
        return stat_path(path, dir_fd=dir_fd)

    def observe_directory_inventory(path):
        if isinstance(path, int):
            opened = Path(os.readlink(f"/proc/self/fd/{path}"))
            if opened == destination or opened.is_relative_to(destination):
                inventories.append(opened)
        return enumerate_directory(path)

    monkeypatch.setattr(os, "scandir", observe_directory_inventory)
    monkeypatch.setattr(os, "lstat", observe_receipt_stat)
    if late_change:
        finish_marker = journal._confirm_settled

        def finish_then_change(path, record):
            nonlocal namespace_changed
            finish_marker(path, record)
            if change == "late-metadata":
                os.utime(final_leaf, ns=(leaf_stat.st_atime_ns, leaf_stat.st_mtime_ns + 2_000_000_000))
            elif change == "late-name":
                (final_leaf.parent / "new.bin").write_bytes(b"another ordinary file")
                namespace_changed = True
            else:
                mounts = journal.linux_mountinfo_roots()
                monkeypatch.setattr(
                    journal, "linux_mountinfo_roots",
                    lambda: [*mounts, ("0:1", "/", str(final_leaf.parent))],
                )

        monkeypatch.setattr(journal, "_confirm_settled", finish_then_change)

    receipt = binding.settle_pending()
    if late_change:
        assert receipt is False
        assert journal.read(str(marker))["phase"] == "settled"
        assert not source.exists() and os.path.samestat(destination.stat(), root_stat)
        assert final_leaf.read_bytes() == b"fixture data"
        return
    assert isinstance(receipt, journal.NativeRenameReceipt)
    if change == "other-marker":
        other = replace(binding, path=str(settings / "other-marker"))
        journal.write(other.path, receipt.record)
        with pytest.raises(OSError, match="handoff is not proved"):
            other.handoff(receipt, directory_publication_accepted=True)
        assert journal.read(other.path) == receipt.record
        assert journal.read(binding.path) == receipt.record
        return

    print(f"native Final descriptor enumerations: {len(inventories)}, leaf receipt stats: {leaf_stat_reads}")
    assert inventories == [destination, final_leaf.parent] * 2
    assert leaf_stat_reads == len(leaves)
    assert receipt.is_current()
    assert journal.read(str(marker))["phase"] == "settled"
    with pytest.raises(OSError, match="handoff is not proved"):
        binding.handoff(receipt)
    assert journal.read(str(marker)) == receipt.record

    if change == "before-handoff":
        os.utime(final_leaf, ns=(leaf_stat.st_atime_ns, leaf_stat.st_mtime_ns + 2_000_000_000))
        assert os.path.samestat(destination.stat(), root_stat)
        assert not receipt.is_current()
        with pytest.raises(OSError, match="handoff is not proved"):
            binding.handoff(receipt, directory_publication_accepted=True)
        assert journal.read(str(marker)) == receipt.record
        assert not source.exists() and final_leaf.read_bytes() == b"fixture data"
        return

    sync_directory = journal.sync_directory
    removal_syncs = []

    def observe_cleanup(path, **kwargs):
        if path == str(settings) and not marker.exists():
            removal_syncs.append(path)
        sync_directory(path, **kwargs)

    monkeypatch.setattr(journal, "sync_directory", observe_cleanup)
    binding.handoff(receipt, directory_publication_accepted=True)
    assert removal_syncs == [str(settings)]
    assert not marker.exists() and not source.exists()
    assert os.path.samestat(destination.stat(), root_stat)
    assert os.path.samestat(final_leaf.stat(), leaf_stat)
    assert final_leaf.read_bytes() == b"fixture data"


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


def test_nonempty_retired_tree_never_opens_unrelated_journals(tmp_path, monkeypatch):
    stage, config = tmp_path / "stage", tmp_path / "config"
    config.mkdir()
    claim = stage / (".seedsync-retire-" + "a" * 48)
    claim.mkdir(parents=True)
    (claim / "payload").write_bytes(b"keep")
    calls = []

    def unknown(*args):
        calls.append(args)
        return None

    monkeypatch.setattr(journal, "_journal_claims", unknown)

    def cleanup():
        return list(journal.cleanup_empty_legacy_claims(
            str(config / "settings.cfg"), str(stage), scan_limit=128, tree_limit=1024,
            contains_mount=lambda _: False, sync_parent=lambda _: pytest.fail("unexpected removal"),
        ))

    result, = cleanup()
    assert result.reason == "nonempty" and calls == []
    assert (claim / "payload").read_bytes() == b"keep"
    empty = stage / (".seedsync-retire-" + "b" * 48)
    empty.mkdir()
    assert [row.reason for row in cleanup()] == ["nonempty"]
    assert len(calls) == 1 and empty.is_dir()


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


@pytest.mark.skipif(not Path("/proc/self/mountinfo").is_file(), reason="requires native Linux retirement")
@pytest.mark.parametrize("change", ["parents", "root", "stage", "destination", "source", "link", "malformed"])
def test_stale_native_intent_can_only_release_an_untouched_file(tmp_path, change):
    stage, final = tmp_path / "stage", tmp_path / "final"
    source, destination = (root / "nested" / "child" / "file.bin" for root in (stage, final))
    source.parent.mkdir(parents=True)
    destination.parent.mkdir(parents=True)
    source.write_bytes(b"fixture data")
    marker = tmp_path / journal.native_marker_name('["pair","root"]', '["pair","fixture"]')
    binding = journal.NativeRenameBinding(str(marker), ["fixture"], str(source), str(destination),
                                          (str(stage), str(final)))
    record = binding.prepare(source.stat()).record
    assert record is not None
    (final if change == "root" else final / "nested").rename(tmp_path / "previous")
    destination.parent.mkdir(parents=True)
    if change == "stage":
        old = source.parent.rename(tmp_path / "original")
        source.parent.mkdir()
        (old / source.name).rename(source)
    elif change == "destination":
        destination.write_bytes(b"unrelated")
    elif change == "source":
        source.write_bytes(b"other")
    elif change == "link":
        os.link(source, tmp_path / "alias")
    elif change == "malformed":
        record["root_authority"]["final"]["parents"][str(destination.parent)] = []
        journal.write(str(marker), record)
    original = source.stat()
    assert binding.settle_pending() is (None if change == "parents" else False)
    assert marker.exists() == (change != "parents")
    assert os.path.samestat(original, source.stat())
    assert destination.exists() == (change == "destination")
    if destination.exists():
        assert destination.read_bytes() == b"unrelated"
