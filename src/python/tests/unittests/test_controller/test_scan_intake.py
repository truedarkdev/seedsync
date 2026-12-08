"""Scanner intake routing and completed-source admission."""

from datetime import datetime
from types import SimpleNamespace

import pytest

from controller.model_updater import _pop_scan_updates
from controller.scan.intake import completed_source_tokens, scan_session_token
from controller.scan.progressive import _ProgressiveScanAccumulator
from controller.scan.scanner_process import ScannerProcess, ScannerResult


@pytest.mark.parametrize("side", ["local", "remote"])
def test_real_progressive_drain_admits_completed_pair_with_unknown_peer(side):
    process = ScannerProcess(SimpleNamespace(), interval_in_ms=0, verbose=False)
    controller = SimpleNamespace(
        _Controller__path_pairs_by_id={"complete": None, "unknown": None},
    )
    try:
        token = process.session_token
        process._ScannerProcess__publish_result(ScannerResult(
            datetime.now(), [], scanned_path_pair_ids={"complete"}, generation=2,
            session_token=token, is_progress=True, completed_path_pair_ids={"complete"},
            is_full_snapshot=True, full_snapshot_path_pair_ids={"complete"},
        ))
        process._ScannerProcess__publish_result(ScannerResult(
            datetime.now(), [], scanned_path_pair_ids={"unknown"}, generation=3,
            session_token=token, is_progress=True, unknown_path_pair_ids={"unknown"},
        ))
        result = _pop_scan_updates(controller, side, process)
        evidence = getattr(controller, f"_Controller__progressive_{side}_scan_state")

        assert result.unknown_path_pair_ids == {"unknown"}
        assert result.generation == 3
        assert completed_source_tokens(result, evidence, scan_session_token(process)) == {
            "complete": (token, 2),
        }
        assert completed_source_tokens(result, evidence, "stale-session") == {}
        assert completed_source_tokens(result, evidence, None) == {}
        for invalid_token in ((token, True), (token, -1), (token,), ("wrong-owner", 2)):
            result._scan_authority_tokens_by_pair = {"complete": invalid_token}
            assert completed_source_tokens(result, evidence, token) == {}
        result._scan_authority_tokens_by_pair = {"complete": (token, 2)}
        result.failed = True
        assert completed_source_tokens(result, evidence, token) == {}
        result.failed = False
        evidence.set_session_token("replacement")
        assert completed_source_tokens(result, evidence, token) == {}
    finally:
        process.close_queues()


def test_legacy_result_discards_only_unbound_fence_free_placeholder():
    legacy = ScannerResult(datetime.now(), [])
    controller = SimpleNamespace()
    process = SimpleNamespace(pop_latest_result=lambda: legacy)

    placeholder = _ProgressiveScanAccumulator()
    controller._Controller__progressive_local_scan_state = placeholder
    assert _pop_scan_updates(controller, "local", process) is legacy
    assert not hasattr(controller, "_Controller__progressive_local_scan_state")

    placeholder.set_session_token("bound")
    controller._Controller__progressive_local_scan_state = placeholder
    assert _pop_scan_updates(controller, "local", process) is legacy
    assert controller._Controller__progressive_local_scan_state is placeholder
