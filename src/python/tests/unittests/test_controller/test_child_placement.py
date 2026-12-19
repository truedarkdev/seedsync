import errno
import os
from contextlib import ExitStack
from unittest.mock import Mock, patch

import pytest

from controller.placement_completion import PlacementOperation, PlacementOutcome
from controller.child_placement import (
    AnchoredChild, ChildPlacement, ChildPlacementOffer, ChildPlacementSource, MergeLeafOffer, _prepare,
    _sync_stage_after_settlement, open_parent,
)
from controller.child_placement_retries import ChildPlacementRetries
from controller.child_resume import ChildResumeOwner
from controller.controller_persist import ControllerPersist
from controller.native_child_placement import NativeChildAttempt, NativeChildRecovery, NativeChildScope
from controller.placement_commands import PlacementCommandScope
from controller.placement_publication import MergedDirectorySync
from controller.retry_move import MoveFromStagingResult


pytestmark = pytest.mark.skipif(not os.path.isdir("/proc/self/fd"), reason="requires descriptor paths")


def test_native_child_logical_gate_only_looks_up_the_exact_leaf_and_directory():
    class CountedAttempts(dict):
        visited = 0
        reads = 0

        def values(self):
            for attempt in super().values():
                self.visited += 1
                yield attempt

        def get(self, *args):
            self.reads += 1
            return super().get(*args)

    owner = NativeChildRecovery()
    directory = NativeChildAttempt(NativeChildScope("pair", "directory"), Mock())
    leaf = NativeChildAttempt(NativeChildScope("pair", "directory/leaf"), Mock())
    for index in range(2048):
        owner.register(NativeChildAttempt(NativeChildScope("other", f"directory/leaf-{index}"), Mock()))
    owner.register(directory)
    owner.register(leaf)
    attempts = owner._attempts = CountedAttempts(owner._attempts)

    assert not owner.unresolved_root("pair", "elsewhere/leaf")
    assert not owner.unresolved_root(None, "directory/leaf")
    assert owner.unresolved_root("pair", "directory/leaf", ignore=leaf.placement)
    assert owner.unresolved_root("pair", "directory/leaf", ignore=directory.placement)
    assert not owner.unresolved_root("pair", "directory/sibling", ignore=directory.placement)
    assert owner.unresolved_root("pair", "directory\\leaf")
    assert owner.unresolved_root("pair", "directory")
    assert attempts.visited == 0
    assert attempts.reads <= 12


def test_staging_child_scan_batch_cannot_take_a_native_merge_leaf():
    owner = NativeChildRecovery()
    leaf = Mock()
    plan = Mock(root="directory", remaining={"leaf": leaf})
    plan.is_current.return_value = True
    assert owner.admit_merge_plan("pair", plan)

    select = ChildPlacementOffer.select
    assert select(owner, "directory", "leaf", "pair", scan_batch=True) is None
    selected = select(owner, "directory", "leaf", "pair", scan_batch=False)
    assert selected.file_id == NativeChildScope("pair", "directory/leaf").file_id
    assert selected.merge.plan is plan and selected.merge.leaf is leaf
    peer = select(owner, "directory", "leaf", "other", scan_batch=True)
    assert peer.merge is None and peer.scope.pair_id == "other"


def test_native_merge_submits_the_exact_selected_leaf_and_rejects_replaced_selection():
    recovery = NativeChildRecovery()
    leaf = Mock(relative="nested/leaf")
    plan = Mock(root="directory", remaining={leaf.relative: leaf})
    plan.scope.leaf_is_stopped.return_value = False
    plan.is_current.return_value = True
    assert recovery.admit_merge_plan("pair", plan)
    selected = ChildPlacementOffer.from_merge("pair", MergeLeafOffer(plan, leaf))
    publish = Mock(return_value=MoveFromStagingResult.DEFERRED)
    retries = ChildPlacementRetries(())

    def submit():
        return selected.submit_merge(recovery, retries, lambda _: False, publish)

    assert submit() is MoveFromStagingResult.DEFERRED
    assert publish.call_args.args[0] is selected
    replacement = Mock(relative=leaf.relative)
    plan.remaining[leaf.relative] = replacement
    assert submit() is MoveFromStagingResult.DEFERRED
    publish.assert_called_once()
    assert recovery.owns_merge_plan("pair", plan)

    plan.remaining[leaf.relative] = leaf
    retries.failed(selected.file_id)
    assert submit() is MoveFromStagingResult.FAILED
    assert recovery.merge_plan("pair", "directory") is None
    publish.assert_called_once()


@pytest.mark.parametrize("retained", [False, True])
def test_child_offer_releases_only_a_reservation_not_taken_over_by_native_work(retained):
    recovery = NativeChildRecovery()
    offer = ChildPlacementOffer.select(recovery, "directory", "leaf", "pair", scan_batch=False)
    token = object()
    reserve = Mock(return_value=token)
    release = Mock()
    with pytest.raises(OSError, match="observer failed"):
        with offer.reserve(recovery, reserve, release) as reservation:
            assert reservation is token
            if retained:
                scope = NativeChildScope("pair", "directory/leaf")
                recovery.register(NativeChildAttempt(scope, Mock(), reservation=token))
            raise OSError("observer failed")
    reserve.assert_called_once_with(offer.file_id)
    if retained:
        release.assert_not_called()
    else:
        release.assert_called_once_with(offer.file_id, token)


@pytest.mark.parametrize("matched_resume, child_stopped", [(False, False), (True, True), (True, False)])
def test_stopped_parent_requires_a_grant_and_preserves_a_child_stop(matched_resume, child_stopped):
    recovery = NativeChildRecovery()
    offer = ChildPlacementOffer.select(recovery, "directory", "leaf", "pair", scan_batch=False)
    resume = Mock() if matched_resume else None
    authorize_resume = Mock(return_value=resume)
    copies, read_source = Mock(), Mock()

    def stopped(name, pair):
        return pair == "pair" and (name == "directory" or child_stopped)

    proof = offer.authorize(recovery, ChildPlacementRetries(()), copies, Mock(), stopped, read_source,
                            authorize_resume, batch_current=None)
    authorize_resume.assert_called_once()
    read_source.assert_not_called()
    if matched_resume and not child_stopped:
        assert proof is not None and proof.resume is resume
        copies.discard.assert_not_called()
    else:
        assert proof is None
        copies.discard.assert_called_once_with(offer.file_id)


@pytest.mark.parametrize("result,completed,placed", [
    (MoveFromStagingResult.DEFERRED, False, False),
    (MoveFromStagingResult.FAILED, False, False),
    (MoveFromStagingResult.CONFLICT, False, False),
    (MoveFromStagingResult.ALREADY_COMPLETED, True, False),
    (MoveFromStagingResult.COMPLETED, True, True),
])
def test_settle_child_result_updates_only_the_selected_leaf(result, completed, placed):
    persist = ControllerPersist()
    persist.downloaded_file_names.add("other")
    persist.final_move_succeeded_file_names.add("other")
    retries = ChildPlacementRetries((10,))
    retries.failed("selected")
    retries.failed("other")
    owner = Mock(spec=ChildResumeOwner)
    receipt = object()

    operation = PlacementOperation(persist, "selected")
    assert operation.settle_child(PlacementOutcome.resolve(result), retries, owner, receipt) is completed
    assert persist.downloaded_file_names == ({"other", "selected"} if completed else {"other"})
    assert persist.final_move_succeeded_file_names == ({"other", "selected"} if placed else {"other"})
    assert retries.blocked("other")
    assert retries.failures("selected") == (0 if completed else 1 if result is MoveFromStagingResult.DEFERRED else 2)
    if placed:
        owner.consume.assert_called_once_with("selected", receipt)
    else:
        owner.consume.assert_not_called()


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
    def wake():
        seen.append("scan")

    if code == errno.EIO:
        with pytest.raises(OSError, match="test cleanup error"):
            _sync_stage_after_settlement(receipt, wake)
        assert not seen
    _sync_stage_after_settlement(receipt, wake)
    assert seen == ["scan"]
