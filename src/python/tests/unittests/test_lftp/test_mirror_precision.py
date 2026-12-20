"""Use the real status intake and root projection to check MIRROR precision."""

from unittest.mock import MagicMock

import pytest

from controller.split_root_progress import project_transfer
from lftp.job_status_parser import LftpJobStatusParser
from system import SystemFile
from transfer.observation import poll_transfers


def _poll(header, *, private=True, options="", detail=""):
    from tests.unittests.test_lftp.test_lftp import TestLftp

    backend = TestLftp._build_status_poll_test_lftp()
    backend._Lftp__job_status_parser = LftpJobStatusParser()
    frame = (
        "jobs -v\n[0] queue (sftp://user:@host)\nsftp://user:@host/remote\nQueue is running.\n"
        f"[1] mirror -c {options}/remote/item /local/ -- {header} 4.00 MiB/s\n{detail}"
    )
    backend._Lftp__run_command = MagicMock(return_value=frame)
    poll = poll_transfers(backend, private, None)
    assert poll.healthy and len(poll.statuses) == 1
    return poll.statuses[0]


@pytest.mark.parametrize("private", [False, True])
@pytest.mark.parametrize("options", ["", "--exclude '^established$' "])
def test_rounded_folder_does_not_claim_more_than_verified_restart(private, options):
    status = _poll("19M/63M (29%)", private=private, options=options)
    # A 60 MiB transfer interrupted at 18,414,784 bytes, with a separate final leaf.
    root = SystemFile("item", 62_914_560 + 9728, True)
    transfer = project_transfer(status.total_transfer_state, root, None, job_id=1,
                                kind=status.type, verified_final=9728)
    assert 18_000_000 <= transfer.size_local <= 18_414_784 + 9728
    assert transfer.percent_local == 29
    assert transfer.speed == 4 * 1024**2
    resumed = project_transfer(_poll("0/45M (0%)").total_transfer_state, root, None,
                               job_id=2, kind=status.type, verified_final=9728, resumed_bytes=18_414_784)
    assert resumed.size_local == 18_414_784 + 9728
    assert resumed.percent_local >= transfer.percent_local


@pytest.mark.parametrize("header,minimum,maximum", [
    ("0/63M (0%)", 0, 0),
    ("17/100 (17%)", 17, 17),
    ("9007199254740993/10000000000000000 (90%)", 9007199254740993, 9007199254740993),
    ("1.5MiB/64MiB (2%)", 1_572_864, 1_572_864),
    ("999k/63M (1%)", 998_001, 998_001),
    ("1.0M/63M (1%)", 999_001, 999_001),
    ("9.9M/63M (15%)", 9_800_001, 9_800_001),
    ("10M/63M (15%)", 9_900_001, 9_900_001),
    ("11M/63M (15%)", 10_000_001, 10_000_001),
    ("1.5M/63M (2%)", 1_400_000, 1_500_000),
    ("4.1M/63M (6%)", 4_000_000, 4_100_000),
    ("16M/63M (23%)", 15_000_000, 15_003_888),
    ("1.2G/4.0G (30%)", 1_170_000_000, 1_200_000_000),
    ("1.2T/4.0T (30%)", 1_170_000_000_000, 1_200_000_000_000),
])
def test_completed_bytes_respect_numeric_precision(header, minimum, maximum):
    received = _poll(header).total_transfer_state.size_local
    assert minimum <= received <= maximum


def test_exact_child_counter_and_reported_job_size_are_preserved():
    status = _poll("19M/63M (29%)", detail=" \\transfer `part'\n`part', got 18414784 of 62914560 (29%)\n")
    assert status.total_transfer_state.size_remote == 63_000_000
    [(name, counter)] = status.get_active_file_transfer_states()
    assert name == "part"
    assert counter.size_local == 18_414_784
    assert status.total_transfer_state.size_local == 18_414_784
    assert counter.size_remote == 62_914_560
