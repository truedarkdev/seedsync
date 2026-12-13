import errno
import os
from contextlib import ExitStack
from unittest.mock import Mock, patch

import pytest

from controller.child_placement import (
    AnchoredChild, ChildPlacement, ChildPlacementSource, _prepare, _sync_stage_after_settlement, open_parent,
)
from controller.placement_commands import PlacementCommandScope
from controller.placement_publication import MergedDirectorySync
from controller.retry_move import MoveFromStagingResult


pytestmark = pytest.mark.skipif(not os.path.isdir("/proc/self/fd"), reason="requires descriptor paths")


@pytest.mark.parametrize("part", ["", ".", "..", "a/b", "/absolute", "a\x00"])
def test_accept_only_one_directory_component(tmp_path, part):
    (tmp_path / "a" / "b").mkdir(parents=True)
    assert open_parent(str(tmp_path), [part], False) is None


@pytest.mark.parametrize("link", [False, True])
def test_racing_parent_creation_reopens_real_directory_only(tmp_path, link):
    parent = tmp_path / "folder"
    mkdir = os.mkdir

    def race(component, *, dir_fd):
        if link:
            parent.symlink_to(tmp_path, target_is_directory=True)
        else:
            mkdir(parent)
        mkdir(component, dir_fd=dir_fd)

    with patch.object(os, "mkdir", race), patch.object(os, "supports_dir_fd", {os.open, race}):
        descriptor = open_parent(str(tmp_path), ["folder"], True)
    if link:
        assert descriptor is None
    else:
        try:
            assert os.path.samestat(parent.stat(), os.fstat(descriptor))
        finally:
            os.close(descriptor)


@pytest.mark.parametrize("name", ["folder\\leaf", "folder/other"])
def test_child_does_not_substitute_a_leaf_for_its_resolved_path(tmp_path, name):
    stage, final = tmp_path / "stage", tmp_path / "final"
    (stage / "folder").mkdir(parents=True)
    final.mkdir()
    source = stage / "folder/leaf"
    for candidate in (source, stage / name):
        candidate.write_bytes(b"fixture")
    info = source.stat()
    expected = ChildPlacementSource((info.st_size, info.st_mtime_ns // 1_000_000_000), (0, 0), 0)
    assert expected.bind(info)
    fence = Mock(scope=PlacementCommandScope("folder", name, "pair"))
    fence.is_current.return_value = True
    publish = Mock()
    placement = ChildPlacement(fence, expected, None, None, None)
    result = placement.publish((str(stage), str(final)), object(), Mock(), None, None, lambda *_: False, publish)
    assert result is (MoveFromStagingResult.FAILED if "\\" in name else MoveFromStagingResult.DEFERRED)
    publish.assert_not_called()
    assert source.read_bytes() == (stage / name).read_bytes() == b"fixture"
    assert not list(final.iterdir())


def test_offer_remains_bound_across_replacement_with_same_remote_metadata(tmp_path):
    stage, final = tmp_path / "stage", tmp_path / "final"
    (stage / "folder").mkdir(parents=True)
    final.mkdir()
    source = stage / "folder/leaf"
    source.write_bytes(b"one")
    stamp = source.stat().st_mtime_ns
    expected = ChildPlacementSource((3, stamp // 1_000_000_000), (0, 0), 0)
    roots = str(stage), str(final)
    with ExitStack() as stack:
        def attempt():
            return _prepare(stack, ("folder", "leaf"), roots, expected, lambda: True)

        anchor = attempt()
        assert isinstance(anchor, AnchoredChild)
        assert anchor.still_matches(expected.remote_identity)
        source.rename(tmp_path / "held")
        source.write_bytes(b"two")
        os.utime(source, ns=(stamp, stamp))
        assert not anchor.still_matches(expected.remote_identity)
        assert attempt() is MoveFromStagingResult.DEFERRED
    for descriptor in anchor.parents:
        with pytest.raises(OSError):
            os.fstat(descriptor)


@pytest.mark.parametrize("code", [errno.EIO, errno.ESTALE])
def test_settled_merge_cleanup_distinguishes_retry_from_an_obsolete_parent(monkeypatch, code):
    receipt = MergedDirectorySync("/stage/root", "/final/root", (1, 2), (1, 3))
    seen = []
    errors = [code]

    def sync(bound):
        assert bound is receipt
        if errors:
            raise OSError(errors.pop(), "test cleanup error")

    monkeypatch.setattr(MergedDirectorySync, "sync_stage_parent", sync)
    wake = lambda: seen.append("scan")
    if code == errno.EIO:
        with pytest.raises(OSError, match="test cleanup error"):
            _sync_stage_after_settlement(receipt, wake)
        assert not seen
    _sync_stage_after_settlement(receipt, wake)
    assert seen == ["scan"]
