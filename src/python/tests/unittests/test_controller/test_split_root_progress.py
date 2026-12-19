"""Root counter ownership independently from scan input traversal."""

import pytest

from controller.retained_transfer_progress import _RecentLiveTransferSnapshot, _TransferState
from controller.split_root_progress import (
    SplitRootCounters, add_split_root_scan_credit, apply_local_only_union_progress, project_split_root_counters,
    retain_split_root_live_floor, split_root_stage_checkpoint_limit,
)
from model import ModelFile
from model.transfer import TransferKind
from system import SystemFile


@pytest.mark.parametrize(
    ("raw", "matching", "mirror", "pget", "expected", "scan_credit"),
    [
        (_TransferState(None, None, None, 7, 2), True, False, True, _TransferState(60, 100, 60, 7, 2), True),
        (_TransferState(None, None, None, 7, 2), False, False, True, _TransferState(None, None, None, 7, 2), True),
        (_TransferState(0, 60, 0, 7, 2), True, False, True, _TransferState(0, 100, 0, 7, 2), True),
        (_TransferState(10, 60, 16, 7, 2), False, False, True, _TransferState(50, 100, 50, 7, 2), False),
        (_TransferState(120, 140, 86, 7, 2), False, False, True, _TransferState(100, 100, 100, 7, 2), True),
        (_TransferState(10, 60, 16, 7, 2), True, True, False, _TransferState(30, 100, 30, 7, 2), True),
        (_TransferState(10, 100, 10, 7, 2), True, True, False, _TransferState(30, 100, 30, 7, 2), True),
        (_TransferState(10, 140, 7, 7, 2), True, True, False, _TransferState(30, 100, 30, 7, 2), True),
    ],
)
def test_project_split_root_counters(raw, matching, mirror, pget, expected, scan_credit):
    snapshot = _RecentLiveTransferSnapshot("root", 60, 60, 9, 6, subset_size_local=30, subset_size_remote=60)
    counters = project_split_root_counters(
        raw, 100, snapshot if matching else None, kind=TransferKind.FOLDER_WORK if mirror else TransferKind.SEGMENTED,
    )
    assert counters == SplitRootCounters(expected, scan_credit)


def test_verified_final_credit_uses_subset_floor_once_and_respects_raw_zero():
    snapshot = _RecentLiveTransferSnapshot("root", 50, 50, 9, 6, subset_size_local=30)
    reported = _TransferState(10, None, 10, 7, 2)
    retained = retain_split_root_live_floor(
        reported, snapshot, use_subset_floor=True, keep_percent_floor=False,
    )
    assert add_split_root_scan_credit(
        retained, 100, final_bytes=20, checkpoint_bytes=15, verified_mirror_subset=True,
    ) == _TransferState(50, 100, 50, 7, 2)

    raw_reset = _TransferState(0, 100, 0, 7, 2)
    assert retain_split_root_live_floor(
        raw_reset, snapshot, use_subset_floor=True, keep_percent_floor=False,
    ) == raw_reset
    assert split_root_stage_checkpoint_limit(0, snapshot, previous_observed=True, final_bytes=20) == 0
    assert add_split_root_scan_credit(
        raw_reset, 100, final_bytes=20, checkpoint_bytes=0, verified_mirror_subset=True,
    ) == _TransferState(20, 100, 20, 7, 2)


def test_stage_limit_requires_first_bootstrap_or_continuing_proven_credit():
    checkpoint = _RecentLiveTransferSnapshot("root", 60, 60, 9, 6, subset_size_local=0)
    assert split_root_stage_checkpoint_limit(0, None, previous_observed=False, final_bytes=20) is None
    assert split_root_stage_checkpoint_limit(0, None, previous_observed=True, final_bytes=20) == 0
    assert split_root_stage_checkpoint_limit(0, checkpoint, previous_observed=True, final_bytes=20) == 40
    assert split_root_stage_checkpoint_limit(None, checkpoint, previous_observed=True, final_bytes=20) == 0
    assert split_root_stage_checkpoint_limit(6, checkpoint, previous_observed=True, final_bytes=20) == 40


def test_zero_byte_root_keeps_reported_percent_when_applying_scan_evidence():
    raw = _TransferState(5, None, 25, 7, 2)
    assert add_split_root_scan_credit(
        raw, 0, final_bytes=0, checkpoint_bytes=0, verified_mirror_subset=True,
    ) == _TransferState(0, 0, 25, 7, 2)


def test_display_union_preserves_scanner_occurrences_and_uses_last_visible_source():
    remote = SystemFile("release", 10, True)
    remote.add_child(SystemFile("nested", 10, True))
    local = SystemFile("release", 14, True)
    for size in (4, 7):
        nested = SystemFile("nested", size, True)
        nested.add_child(SystemFile("final-only.bin", size, False))
        local.add_child(nested)
    local.add_child(SystemFile("not-rendered.bin", 3, False))

    rendered = ModelFile("release", True)
    nested = ModelFile("nested", True)
    rendered.add_child(nested)
    for directory in (rendered, nested):
        directory.remote_size = 10
        directory.transferred_size = 2
    apply_local_only_union_progress(rendered, remote, local)

    assert (rendered.display_size_total, rendered.display_transferred_size) == (24, 16)
    assert (nested.display_size_total, nested.display_transferred_size) == (17, 9)
    assert (rendered.transferred_size, nested.transferred_size) == (2, 2)


@pytest.mark.parametrize("blocked", ["is_staging", "has_staging_collision"])
def test_display_union_excludes_blocked_ancestor_but_projects_eligible_nested_directory(blocked):
    remote = SystemFile("release", 40, True)
    remote_parent = SystemFile("parent", 40, True)
    remote_parent.add_child(SystemFile("nested", 40, True))
    remote.add_child(remote_parent)
    local = SystemFile("release", 28, True)
    local_parent = SystemFile("parent", 28, True)
    setattr(local_parent, blocked, True)
    local.add_child(local_parent)
    local_nested = SystemFile("nested", 28, True)
    local_parent.add_child(local_nested)
    local_nested.add_child(SystemFile("final-only.bin", 12, False))
    local_nested.add_child(SystemFile("temporary.bin", 9, False, is_staging=True))
    local_nested.add_child(SystemFile(".seedsync-publish-z324abcd", 7, False))

    rendered = ModelFile("release", True)
    parent = ModelFile("parent", True)
    nested = ModelFile("nested", True)
    rendered.add_child(parent)
    parent.add_child(nested)
    for directory in (rendered, parent, nested):
        directory.remote_size = 40
        directory.transferred_size = 0
    apply_local_only_union_progress(rendered, remote, local)

    assert (rendered.display_size_total, parent.display_size_total) == (None, None)
    assert (nested.display_size_total, nested.display_transferred_size) == (52, 12)
    assert (rendered.transferred_size, parent.transferred_size, nested.transferred_size) == (0, 0, 0)
