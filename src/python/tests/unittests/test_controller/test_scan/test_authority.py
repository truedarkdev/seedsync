from datetime import datetime

import pytest

from controller.scan.authority import ScanAuthorityIntake
from controller.scan.scanner_process import ScannerResult


BASELINES = (("local", 4), ("remote", 2))


def result(**values):
    options = dict(session_token="local", generation=9, scanned_path_pair_ids={"a"})
    return ScannerResult(datetime.now(), [], **(options | values))


def test_partial_pair_can_publish_before_its_peer_and_uses_its_exact_token():
    partial = result(is_scan_final=False, completed_path_pair_ids={"a"}, unknown_path_pair_ids={"b"})
    partial._scan_authority_tokens_by_pair = {"a": ("local", 5)}
    intake = ScanAuthorityIntake("local", partial)

    assert intake.updates == {"a": ("local", 5)}
    ready = intake.decide("a", "initial_rescan", BASELINES, None, intake.updates["a"])
    assert ready.receipt == ("local", 5)
    assert ready.disposition == "token_recorded"
    assert intake.decide("b", "initial_rescan", BASELINES, None, None).disposition == "pair_unknown"
    assert not intake.may_fail_intents


@pytest.mark.parametrize("marker, ignored", [
    ({}, "missing"),
    (None, "invalid"),
    ({"a": ("local", True)}, "invalid"),
    ({"a": ("local", 2**63)}, "invalid"),
    ({"a": ("other-run", 5)}, "session_mismatch"),
    ({"a": ("local", 3)}, "older"),
    ({"a": ("local", 4)}, "equal"),
])
def test_explicit_failure_marker_cannot_use_the_newer_aggregate(marker, ignored):
    failure = result(failed=True)
    failure._scan_failure_tokens_by_pair = marker
    intake = ScanAuthorityIntake("local", failure)

    assert intake.updates is None
    decision = intake.decide("a", "initial_rescan", BASELINES, None, None)
    assert decision.selected_failure is True
    assert decision.failure_reason is None
    assert decision.ignored_failure == ignored
    assert intake.decide("b", "initial_rescan", BASELINES, None, None).selected_failure is False


def test_legacy_aggregate_failure_and_terminal_precedence_keep_their_existing_authority():
    recoverable = ScanAuthorityIntake("local", result(failed=True, recoverable_failure_path_pair_ids={"a"}))
    first = recoverable.decide("a", "initial_rescan", BASELINES, None, None)
    assert first.failure_reason == "initial_local_scan_recoverable_failed"
    assert first.failure_marker.source == "aggregate_compatibility"

    failure = result(failed=True, recoverable_failure_path_pair_ids={"a"}, terminal_failure_path_pair_ids={"a"})
    failure._scan_failure_tokens_by_pair = {"a": ("local", 5)}
    terminal = ScanAuthorityIntake("local", failure)
    next_result = terminal.decide("a", "initial_rescan", BASELINES, first.failure_reason, None)
    assert next_result.failure_reason == "initial_local_scan_failed"
    assert next_result.failure_marker.source == "pair"
    assert recoverable.decide("a", "initial_rescan", BASELINES, next_result.failure_reason, None).failure_reason is None


def test_final_unknown_and_missing_token_have_distinct_scoped_queue_outcomes():
    final_unknown = ScanAuthorityIntake("local", result(unknown_path_pair_ids={"a"}))
    assert final_unknown.decide("a", "initial_rescan", BASELINES, None, None).failure_reason == "initial_local_scan_unknown"
    assert final_unknown.decide("b", "initial_rescan", BASELINES, None, None).failure_reason is None

    missing = result()
    missing._scan_authority_tokens_by_pair = {}
    intake = ScanAuthorityIntake("local", missing)
    decision = intake.decide("a", "initial_rescan", BASELINES, None, ("local", 4))
    assert intake.updates == {}
    assert decision.disposition == "pair_token_invalid"
    assert decision.failure_reason == "initial_local_scan_token_missing"


@pytest.mark.parametrize("targeted, expected", [(False, "initial_local_scan_failed"), (True, None)])
def test_legacy_anonymous_failure_only_applies_to_the_non_targeted_anonymous_scope(targeted, expected):
    failure = result(failed=True, scanned_path_pair_ids={None}, is_targeted_scan=targeted)
    intake = ScanAuthorityIntake("local", failure)

    assert intake.decide(None, "initial_rescan", BASELINES, None, None).failure_reason == expected
    assert intake.decide("a", "initial_rescan", BASELINES, None, None).failure_reason is None
