"""Scanner intake routing and completed-source admission."""

from datetime import datetime
from types import SimpleNamespace

import pytest

from controller.model_updater import _pop_scan_updates
from controller.scan.intake import (
    completed_source_tokens, current_pair_scan_cohort, fallback_side_scan_token, scan_session_token,
)
from controller.scan.progressive import _ProgressiveScanAccumulator
from controller.scan.scanner_process import ScannerProcess, ScannerResult


@pytest.fixture
def pair_scanner():
    process = ScannerProcess(
        SimpleNamespace(scanned_path_pair_ids=lambda: {"selected", "peer"}),
        interval_in_ms=0, verbose=False,
    )
    try:
        yield process
    finally:
        process.close_queues()


def _admit_scan(process, scope):
    with process.root_scan_admission_lock:
        return process._ScannerProcess__admit_scan_generation_locked(scope)


def test_current_pair_cohort_uses_inclusive_floor_and_current_generation(pair_scanner):
    older = _admit_scan(pair_scanner, None)
    floor = _admit_scan(pair_scanner, {"selected"})
    current = _admit_scan(pair_scanner, {"peer"})
    session = pair_scanner.session_token
    assert current_pair_scan_cohort(pair_scanner, "selected", (session, floor)) == (session, current, floor)
    assert current_pair_scan_cohort(pair_scanner, "selected", (session, current)) == (session, current, floor)
    for rejected in ((session, older), (session, current + 1), ("replaced", floor), (session, True), (session,)):
        assert current_pair_scan_cohort(pair_scanner, "selected", rejected) is None

    replacement = ScannerProcess(SimpleNamespace(), interval_in_ms=0, verbose=False)
    try:
        replacement_generation = _admit_scan(replacement, None)
        assert current_pair_scan_cohort(replacement, "selected", (session, replacement_generation)) is None
        assert current_pair_scan_cohort(
            replacement, "selected", (replacement.session_token, replacement_generation),
        ) == (replacement.session_token, replacement_generation, replacement_generation)
    finally:
        replacement.close_queues()


def test_fallback_side_requires_its_exact_final_or_retained_token(pair_scanner):
    generation = _admit_scan(pair_scanner, {"selected"})
    session = pair_scanner.session_token
    token = (session, generation)
    process = pair_scanner
    process._ScannerProcess__publish_result(ScannerResult(
        datetime.now(), [], scanned_path_pair_ids={"selected"}, generation=generation,
        session_token=session, is_progress=True, completed_path_pair_ids={"selected"},
        is_full_snapshot=True, full_snapshot_path_pair_ids={"selected"},
    ))
    controller = SimpleNamespace(_Controller__path_pairs_by_id={"selected": None, "peer": None})
    result = _pop_scan_updates(controller, "local", process)
    evidence = controller._Controller__progressive_local_scan_state
    recorded = {"local": {"selected": token}, "remote": {}}
    expected = (token, generation)
    assert fallback_side_scan_token(
        process, evidence, "selected", side="remote", supplied=True, result=result, recorded_tokens=recorded,
    ) == expected
    assert fallback_side_scan_token(
        process, evidence, "selected", side="local", supplied=False, result=None, recorded_tokens=recorded,
    ) == expected
    assert fallback_side_scan_token(
        process, evidence, "selected", side="remote", supplied=False, result=result, recorded_tokens=recorded,
    ) is None
    assert fallback_side_scan_token(
        process, evidence, "selected", side="local", supplied=True, result=None, recorded_tokens=recorded,
    ) is None

    original_tokens = result._scan_authority_tokens_by_pair
    result._scan_authority_tokens_by_pair = {"peer": token}
    assert fallback_side_scan_token(
        process, evidence, "selected", side="local", supplied=True, result=result, recorded_tokens=recorded,
    ) is None
    result._scan_authority_tokens_by_pair = original_tokens
    result.is_scan_final = False
    assert fallback_side_scan_token(
        process, evidence, "selected", side="local", supplied=True, result=result, recorded_tokens=recorded,
    ) is None
    result.is_scan_final = True
    result.failed = True
    assert fallback_side_scan_token(
        process, evidence, "selected", side="local", supplied=True, result=result, recorded_tokens=recorded,
    ) is None
    assert fallback_side_scan_token(
        process, evidence, "selected", side="local", supplied=False, result=result, recorded_tokens=recorded,
    ) == expected
    _admit_scan(process, {"selected"})
    assert fallback_side_scan_token(
        process, evidence, "selected", side="local", supplied=False, result=None, recorded_tokens=recorded,
    ) is None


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
