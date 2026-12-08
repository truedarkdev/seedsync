"""Published scan-side facts distinguish received and standing evidence."""

from datetime import datetime

import pytest

from controller.scan.progressive import _ProgressiveScanAccumulator
from controller.scan.publication import ScanSidePublication, scan_side_publication
from controller.scan.scanner_process import ScannerResult


@pytest.mark.parametrize(
    ("failed", "unknown", "final"),
    [(False, set(), True), (True, set(), False), (False, {"peer"}, False)],
)
def test_received_result_owns_final_full_generation_and_counts(failed, unknown, final):
    evidence = _ProgressiveScanAccumulator()
    result = ScannerResult(
        datetime.now(), [], scanned_path_pair_ids={"selected", "peer"},
        completed_path_pair_ids={"selected"}, unknown_path_pair_ids=unknown,
        generation=7, failed=failed, is_scan_final=True, is_full_snapshot=True,
    )
    assert scan_side_publication(
        result, evidence, progressive=True, previous_generation=19, session_changed=True,
    ) == ScanSidePublication(
        generation=7, final=final, full=True, scanned_count=2, completed_count=1,
        unknown_count=len(unknown),
    )


def test_absent_side_retains_only_settled_evidence_and_resets_replaced_generation():
    evidence = _ProgressiveScanAccumulator()
    evidence.apply([ScannerResult(
        datetime.now(), [], scanned_path_pair_ids={"selected"},
        completed_path_pair_ids={"selected"}, full_snapshot_path_pair_ids={"selected"},
        generation=7, session_token="scan-a", is_progress=True, is_full_snapshot=True,
    )])
    assert scan_side_publication(
        None, evidence, progressive=True, previous_generation=7, session_changed=False,
    ) == ScanSidePublication(7, True, True, 0, 0, 0)
    assert scan_side_publication(
        None, evidence, progressive=False, previous_generation=7, session_changed=False,
    ) == ScanSidePublication(7, False, True, 0, 0, 0)

    evidence.apply([ScannerResult(
        datetime.now(), [], scanned_path_pair_ids={"peer"}, unknown_path_pair_ids={"peer"},
        generation=8, session_token="scan-a", is_progress=True, is_scan_final=False,
    )])
    assert scan_side_publication(
        None, evidence, progressive=True, previous_generation=8, session_changed=False,
    ) == ScanSidePublication(8, False, False, 0, 0, 0)

    evidence.set_session_token("scan-b")
    assert scan_side_publication(
        None, evidence, progressive=True, previous_generation=8, session_changed=True,
    ) == ScanSidePublication(0, False, False, 0, 0, 0)
    assert scan_side_publication(
        None, evidence, progressive=True, previous_generation=True, session_changed=False,
    ) == ScanSidePublication(0, False, False, 0, 0, 0)
