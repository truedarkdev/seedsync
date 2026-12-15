from unittest.mock import Mock

import pytest

from controller.recent_transfer_evidence import RecentTransferReuse
from controller.retained_transfer_progress import _TransferState
from controller.root_transfer_selection import (
    RootTransferAdmission, admit_root_transfer, counterless_transfer, observed_stop,
    queued_transfer, running_transfer, stopped_without_status, transfer_without_status,
)
from lftp import LftpJobStatus
from model import ModelFile


RAW = _TransferState(37, 100, 37, 9, 4)
COUNTERLESS = _TransferState(None, 100, None, 7, 5)
FLOOR = _TransferState(62, 100, 62, None, None)


def status(state):
    return LftpJobStatus(4, LftpJobStatus.Type.PGET, state, "payload.bin", "")


@pytest.mark.parametrize("job, projected, stopped, expected", [
    (None, None, False, RootTransferAdmission.NO_STATUS),
    (None, None, True, RootTransferAdmission.STOPPED_NO_STATUS),
    (status(LftpJobStatus.State.RUNNING), RAW, True, RootTransferAdmission.STOPPED_OBSERVED),
    (status(LftpJobStatus.State.RUNNING), COUNTERLESS, True, RootTransferAdmission.STOPPED_OBSERVED),
    (status(LftpJobStatus.State.RUNNING), RAW._replace(size_local=0, percent_local=0), False,
     RootTransferAdmission.RUNNING),
    (status(LftpJobStatus.State.RUNNING), COUNTERLESS, False, RootTransferAdmission.COUNTERLESS),
    (status(LftpJobStatus.State.RUNNING), COUNTERLESS._replace(percent_local=1), False, RootTransferAdmission.RUNNING),
    (status(LftpJobStatus.State.QUEUED), None, False, RootTransferAdmission.QUEUED),
    (status(LftpJobStatus.State.QUEUED), None, True, RootTransferAdmission.STOPPED_STATUS),
])
def test_root_admission_treats_zero_and_percent_as_observed_counters(job, projected, stopped, expected):
    assert admit_root_transfer(job, projected, explicitly_stopped=stopped) is expected


def test_stop_projects_only_retained_counters_and_clears_live_metrics():
    selected = observed_stop(RAW, 100)
    assert selected.state is ModelFile.State.DEFAULT
    assert selected.projected == RAW
    assert selected.current is None
    assert selected.displayed == RAW._replace(speed=None, eta=None)
    assert observed_stop(COUNTERLESS, 100).displayed is None


def test_counterless_candidate_separates_display_evidence_from_current_job_authority():
    same = counterless_transfer(COUNTERLESS, RecentTransferReuse(RAW, False), FLOOR)
    assert same.projected == COUNTERLESS
    assert same.displayed == RAW
    assert same.current is None
    assert same.retained == FLOOR

    newer = counterless_transfer(COUNTERLESS, RecentTransferReuse(RAW, True), None)
    assert newer.current == newer.displayed == RAW
    stale = counterless_transfer(COUNTERLESS, None, FLOOR)
    assert stale.displayed == COUNTERLESS
    assert stale.source == "live_status_without_transfer_counters"
    assert transfer_without_status(RecentTransferReuse(RAW, False)).current is None
    assert transfer_without_status(None).state is ModelFile.State.DEFAULT


def test_stopped_status_loss_only_reads_the_first_available_authority():
    found = Mock(return_value=FLOOR)
    absent = Mock(return_value=None)
    unexpected = Mock(side_effect=AssertionError("unselected transfer read"))
    selected = stopped_without_status(found, unexpected, unexpected)
    assert selected.displayed == FLOOR and selected.source == "retained_stopped_snapshot"
    assert selected.current is None
    selected = stopped_without_status(absent, found, unexpected)
    assert selected.displayed == FLOOR and selected.source == "retained_recent_live_snapshot"
    selected = stopped_without_status(absent, absent, found)
    assert selected.displayed == FLOOR and selected.source == "derived_stopped_staging_scan"
    unexpected.assert_not_called()


def test_queued_counter_override_keeps_the_matched_floor_observation_separate():
    queued = queued_transfer(FLOOR, None)
    assert queued.state is ModelFile.State.QUEUED
    assert queued.displayed is None
    assert queued.source == "retained_stopped_snapshot_without_live_progress"
    assert running_transfer(RAW, FLOOR).source == "live_status_coalesced_with_retained_floor"
