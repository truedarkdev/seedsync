"""Transfer counter retention without touching Builder stores or filesystem."""

import pytest

from controller.retained_transfer_progress import (
    _RecentLiveTransferSnapshot, _TransferState, RetainedProgressEviction,
    coalesce_resumed_progress, retained_progress_without_counters,
)
from controller.transfer_retention import TransferRetention


def test_preserved_mirror_drops_only_its_own_root_and_child_rates():
    retention = TransferRetention()
    recent = retention.recent
    for key, job in (("folder", 3), ("folder/leaf", 3), ("folder/new", 4)):
        recent[key] = _RecentLiveTransferSnapshot("folder", 89, 89, 123, 1, job, "mirror")
    preserved = {"folder": (3, "mirror")}
    assert retention.retire_snapshots({}, preserved, set(), pytest.fail)
    for key in ("folder", "folder/leaf"):
        assert recent[key].speed is None and recent[key].eta is None
        assert recent[key].size_local == 89 and recent[key].percent_local == 89
    assert recent["folder/new"].speed == 123 and recent["folder/new"].eta == 1
    assert not retention.retire_snapshots({}, preserved, set(), pytest.fail)


@pytest.mark.parametrize(
    ("current", "job_id", "job_type", "raw_mirror_bytes", "expected", "eviction"),
    [
        (_TransferState(None, None, None, 7, 9), 4, "mirror", None,
         _TransferState(60, 100, 60, 7, 9), RetainedProgressEviction.NONE),
        (_TransferState(1, 100, 0, 7, 9), 4, "mirror", 1,
         _TransferState(60, 100, 60, 7, 9), RetainedProgressEviction.NONE),
        (_TransferState(20, 100, 20, 7, 9), 4, "mirror", 0,
         _TransferState(20, 100, 20, 7, 9), RetainedProgressEviction.STOPPED),
        (_TransferState(0, 100, 0, 7, 9), 4, "mirror", None,
         _TransferState(0, 100, 0, 7, 9), RetainedProgressEviction.STOPPED),
        (_TransferState(70, 100, 50, 7, 9), 4, "mirror", 50,
         _TransferState(70, 100, 60, 7, 9), RetainedProgressEviction.NONE),
        (_TransferState(70, 100, 70, 7, 9), 4, "mirror", 50,
         _TransferState(70, 100, 70, 7, 9), RetainedProgressEviction.STOPPED),
        (_TransferState(20, 100, 20, 7, 9), 5, "mirror", 1,
         _TransferState(20, 100, 20, 7, 9), RetainedProgressEviction.STOPPED),
        (_TransferState(20, 100, 20, 7, 9), 4, "pget", None,
         _TransferState(20, 100, 20, 7, 9), RetainedProgressEviction.STOPPED),
    ],
)
def test_resume_preserves_metrics_only_for_the_continuing_identity(
        current, job_id, job_type, raw_mirror_bytes, expected, eviction,
):
    snapshot = _RecentLiveTransferSnapshot("root", 60, 60, 20, 30, 4, "mirror")
    assert coalesce_resumed_progress(
        current, snapshot, remote_size=100, job_id=job_id, job_type=job_type, raw_mirror_bytes=raw_mirror_bytes,
    ) == (expected, eviction)


@pytest.mark.parametrize(
    ("final", "authoritative_size", "use_local_growth", "keep", "eviction"),
    [
        (False, None, True, True, RetainedProgressEviction.NONE),
        (False, 80, True, False, RetainedProgressEviction.NONE),
        (False, 80, False, True, RetainedProgressEviction.NONE),
        (False, 0, False, False, RetainedProgressEviction.STOPPED),
        (True, 80, False, False, RetainedProgressEviction.COMPLETED),
    ],
)
def test_missing_counter_retention_uses_independent_local_proof(
        final, authoritative_size, use_local_growth, keep, eviction,
):
    snapshot = _RecentLiveTransferSnapshot("root", 60, 60, 20, 30, 4, "pget")
    assert retained_progress_without_counters(
        snapshot, remote_size=100, final_proven=final,
        authoritative_stopped_size=authoritative_size, use_local_growth=use_local_growth,
    ) == (_TransferState(60, 100, 60, None, None) if keep else None, eviction)
