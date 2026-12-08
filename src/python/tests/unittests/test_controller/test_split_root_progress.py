"""Root counter ownership independently from scan input traversal."""

import pytest

from controller.retained_transfer_progress import _RecentLiveTransferSnapshot, _TransferState
from controller.split_root_progress import (
    SplitRootCounters, add_split_root_scan_credit, project_split_root_counters,
    retain_split_root_live_floor, split_root_stage_checkpoint_limit,
)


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
        raw, 100, snapshot if matching else None, mirror=mirror, pget=pget,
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
