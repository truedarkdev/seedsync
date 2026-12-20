"""Exercise the portable copy fallback at actual publication and cleanup boundaries."""

import errno
import os
from pathlib import Path

import pytest

from controller import placement_publication as fs, placement_scratch


@pytest.mark.parametrize("kind", ["file", "directory", "symlink", "parent", "scratch", "scratch-link"])
@pytest.mark.parametrize("published", [False, True])
def test_rebound_temporary_is_never_cleaned_as_our_payload(tmp_path, monkeypatch, kind, published):
    source, parent = tmp_path / "source", tmp_path / "final"
    parent.mkdir()
    target = parent / "item"
    directory = kind.startswith("scratch")
    if directory:
        source.mkdir()
        (source / "file").write_bytes(b"selected")
        monkeypatch.setattr(fs, "rename_owned_directory", lambda *args: OSError(errno.EXDEV, "copy"))
    else:
        source.write_bytes(b"selected")
    other = tmp_path / "other"
    other.mkdir()
    (other / "untouched").write_bytes(b"foreign")
    observed = []

    def race(src, dst):
        if src == str(source):
            raise OSError(errno.EXDEV, "copy")
        payload = Path(src)
        if published:
            os.rename(src, dst)
        if kind == "parent":
            parent.rename(tmp_path / "old")
            parent.symlink_to(other, target_is_directory=True)
        elif directory:
            payload.parent.rename(tmp_path / "old")
            if kind == "scratch-link":
                payload.parent.symlink_to(other, target_is_directory=True)
            else:
                payload.parent.mkdir()
        elif not published:
            payload.rename(tmp_path / "old")
        if kind == "symlink":
            payload.symlink_to(other, target_is_directory=True)
        elif kind == "directory":
            payload.mkdir()
            (payload / "untouched").write_bytes(b"foreign")
        else:
            payload.write_bytes(b"foreign")
        observed.append(payload)
        if not published:
            raise FileExistsError(errno.EEXIST, "publication conflict")

    monkeypatch.setattr(fs, "rename_no_replace", race)
    with pytest.raises(OSError):
        fs.publish_staging_no_replace(str(source), str(target))
    assert (source / "file" if directory else source).read_bytes() == b"selected"
    assert (other / "untouched").read_bytes() == b"foreign"
    payload, = observed
    if kind == "symlink":
        assert payload.is_symlink()
    elif kind == "directory":
        assert (payload / "untouched").read_bytes() == b"foreign"
    else:
        assert payload.read_bytes() == b"foreign"
    if kind == "scratch-link":
        assert payload.parent.is_symlink()


@pytest.mark.parametrize("kind", ["file", "directory", "symlink"])
def test_claim_detects_late_replacement_between_check_and_rename(tmp_path, monkeypatch, kind):
    path = tmp_path / "temporary"
    path.write_bytes(b"selected")
    entry = placement_scratch.ScratchEntry.bind(str(path))
    rename = placement_scratch.rename_no_replace

    def replace_before_claim(src, dst):
        if Path(src).name == path.name:
            path.rename(tmp_path / "original")
            if kind == "file":
                path.write_bytes(b"foreign")
            elif kind == "directory":
                path.mkdir()
                (path / "untouched").write_bytes(b"foreign")
            else:
                path.symlink_to(tmp_path / "original")
        rename(src, dst)

    monkeypatch.setattr(placement_scratch, "rename_no_replace", replace_before_claim)
    with pytest.raises(OSError, match="temporary entry changed"):
        entry.discard()
    assert (tmp_path / "original").read_bytes() == b"selected"
    if kind == "symlink":
        assert path.is_symlink()
    else:
        assert (path / "untouched" if kind == "directory" else path).read_bytes() == b"foreign"


def test_replaced_temporary_during_failed_preparation_survives(tmp_path, monkeypatch):
    stage, final = tmp_path / "stage", tmp_path / "final"
    stage.write_bytes(b"selected")
    final.mkdir()
    observed = []

    def interrupted(src, dst, **kwargs):
        Path(dst).rename(tmp_path / "original")
        Path(dst).write_bytes(b"foreign")
        observed.append(Path(dst))
        raise OSError(errno.ENOSPC, "copy failed")

    monkeypatch.setattr(fs, "copy_regular_file_to_temporary", interrupted)
    with pytest.raises(OSError, match="copy failed"):
        fs.copy_to_publish_temporary(str(stage), str(final))
    assert observed[0].read_bytes() == b"foreign" and stage.read_bytes() == b"selected"


def test_exclusive_fallback_does_not_unlink_a_replacement_after_sync(tmp_path, monkeypatch):
    temp, final = tmp_path / "private", tmp_path / "final"
    temp.write_bytes(b"selected")
    sync = fs.sync_final_parent_and_verify

    def replace_after_sync(*args, **kwargs):
        sync(*args, **kwargs)
        temp.rename(tmp_path / "original")
        temp.write_bytes(b"foreign")

    monkeypatch.setattr(fs, "sync_final_parent_and_verify", replace_after_sync)
    with pytest.raises(OSError, match="temporary entry changed"):
        fs.publish_temporary_no_replace(str(temp), str(final))
    assert temp.read_bytes() == b"foreign" and final.read_bytes() == b"selected"


def test_unsupported_rename_flags_still_allow_portable_copy(tmp_path, monkeypatch):
    source, final = tmp_path / "source", tmp_path / "final"
    source.write_bytes(b"selected")

    def unavailable(*args):
        raise OSError(errno.ENOTSUP, "no rename flags")

    monkeypatch.setattr(fs, "rename_no_replace", unavailable)
    monkeypatch.setattr(placement_scratch, "rename_no_replace", unavailable)
    fs.publish_staging_no_replace(str(source), str(final))
    assert list(tmp_path.iterdir()) == [final] and final.read_bytes() == b"selected"


def test_failed_directory_publish_never_discards_unobserved_descendants(tmp_path, monkeypatch):
    source, final = tmp_path / "source", tmp_path / "final"
    source.mkdir()
    (source / "leaf").write_bytes(b"selected")
    observed = []

    def reject(src, dst):
        if src == str(source):
            raise OSError(errno.EXDEV, "copy")
        leaf = Path(src) / "leaf"
        leaf.rename(tmp_path / "original")
        leaf.write_bytes(b"foreign")
        observed.append(leaf)
        raise FileExistsError(errno.EEXIST, "collision")

    monkeypatch.setattr(fs, "rename_no_replace", reject)
    monkeypatch.setattr(fs, "rename_owned_directory", lambda *args: OSError(errno.EXDEV, "copy"))
    with pytest.raises(FileExistsError):
        fs.publish_staging_no_replace(str(source), str(final))
    assert observed[0].read_bytes() == b"foreign" and (source / "leaf").read_bytes() == b"selected"


@pytest.mark.parametrize("when", ["copy_complete", "return", "lane"])
@pytest.mark.parametrize("replacement", ["file", "parent", "directory", "nested"])
def test_swap_before_publisher_receives_copy_never_adopts_foreign_payload(tmp_path, monkeypatch, when, replacement):
    stage, parent = tmp_path / "source", tmp_path / "final"
    parent.mkdir()
    target = parent / "item"
    if replacement == "nested":
        stage.mkdir()
        (stage / "leaf").write_bytes(b"selected")
        monkeypatch.setattr(fs, "rename_owned_directory", lambda *args: OSError(errno.EXDEV, "copy"))
    else:
        stage.write_bytes(b"selected")
    observed = []

    def replace(src):
        path = Path(src)
        if replacement == "parent":
            parent.rename(tmp_path / "old")
            parent.mkdir()
        elif replacement == "nested":
            path = path / "leaf"
            path.rename(tmp_path / "old")
        else:
            path.unlink()
        if replacement == "directory":
            path.mkdir()
            path = path / "other"
        path.write_bytes(b"foreign")
        observed.append(path)

    class Lane:
        def copy_private(self, operation):
            result = operation()
            payload, _ = result
            if when == "lane":
                replace(payload)
            return result

    copy = fs.copy_to_publish_temporary

    def after_copy(*args, **kwargs):
        result = copy(*args, **kwargs)
        payload, _ = result
        if when == "return":
            replace(payload)
        return result

    def observe(phase, *_, **fields):
        if when == "copy_complete" and phase == "copy_complete":
            replace(fields["temporary_path"])

    def rename(src, dst):
        if src == str(stage):
            raise OSError(errno.EXDEV, "copy")
        os.rename(src, dst)

    tracker = fs.MoveMutationTracker()
    monkeypatch.setattr(tracker, "record_publication", observe)
    monkeypatch.setattr(fs, "copy_to_publish_temporary", after_copy)
    monkeypatch.setattr(fs, "rename_no_replace", rename)
    with pytest.raises(OSError):
        fs.publish_staging_no_replace(str(stage), str(target), tracker, copy_placement=Lane())
    assert len(observed) == 1 and observed[0].read_bytes() == b"foreign"
    assert not target.exists()
    assert (stage / "leaf" if replacement == "nested" else stage).read_bytes() == b"selected"


@pytest.mark.parametrize("when", ["permit", "capability"])
def test_swapped_payload_cannot_cross_the_publication_permit(tmp_path, monkeypatch, when):
    stage, final = tmp_path / "source", tmp_path / "final"
    stage.write_bytes(b"selected")
    observed = []

    def replace():
        scratch, = tmp_path.glob(".seedsync-publish-*")
        scratch.unlink()
        scratch.write_bytes(b"foreign!")
        observed.append(scratch)

    class Boundary:
        def copy_private(self, operation):
            return operation()

        def publish_no_replace(self, operation):
            if when == "permit" and any(tmp_path.glob(".seedsync-publish-*")):
                replace()
            operation()
            return True

    def rename(src, dst):
        if src == str(stage):
            raise OSError(errno.EXDEV, "copy")
        if when == "capability":
            replace()
            raise OSError(errno.ENOTSUP, "no rename flags")
        os.rename(src, dst)

    monkeypatch.setattr(fs, "rename_no_replace", rename)
    with pytest.raises(OSError):
        fs.publish_staging_no_replace(str(stage), str(final), automatic_move_boundary=Boundary())
    assert len(observed) == 1 and observed[0].read_bytes() == b"foreign!"
    assert not final.exists() and stage.read_bytes() == b"selected"


def test_new_parent_link_back_to_original_directory_is_not_cleanup_authority(tmp_path):
    parent, moved = tmp_path / "parent", tmp_path / "moved"
    parent.mkdir()
    path = parent / "payload"
    path.write_bytes(b"selected")
    entry = placement_scratch.ScratchEntry.bind(str(path))
    parent.rename(moved)
    parent.symlink_to(moved, target_is_directory=True)
    with pytest.raises(OSError):
        entry.discard()
    assert (moved / "payload").read_bytes() == b"selected"
