from dataclasses import replace
from unittest.mock import Mock

import pytest

from controller.scan.authority_trace import record_settled_scan_authority
from controller.scan.publication import (
    ScanSidePublication, SettledScanFacts, SettledScanPublication, settled_scan_outcome,
    stamp_scan_authority_snapshot,
)


@pytest.fixture
def facts():
    return SettledScanFacts(
        progressive=True, joint_final=True, joint_authoritative_before=False, joint_authoritative_after=True,
        publication_required=True, detached_local_adopted=False, detached_local_waiting=False, pair_delta_applied=False,
        pair_delta_allowed=False, pair_delta_fallback=False, source_buckets_adopted=False, full_build=False,
        progressive_delta_applied=False, active_transfer_delta_rejected=False, active_delta_authorization_rejected=False,
        nonempty_bucket_count=1, staged_pair_count=0, comparison_proven_count=2, delta_count=3, local_noop_count=0,
        unknown_overlay_before_count=1, unknown_overlay_current_count=1, unknown_overlay_after_count=1,
        raw_local_reconciliation_before_count=1, raw_local_reconciliation_after_count=2,
        effective_local_reconciliation_after_count=1,
    )


@pytest.mark.parametrize(("changes", "result"), [
    ({"detached_local_adopted": True, "pair_delta_applied": True}, ("adopt", "detached_local_addition_adopted")),
    ({"detached_local_waiting": True, "full_build": True}, ("no_op", "detached_local_addition_pending")),
    ({"pair_delta_applied": True, "source_buckets_adopted": True}, ("adopt", "pair_delta_adopted")),
    ({"source_buckets_adopted": True, "pair_delta_fallback": True}, ("adopt", "source_buckets_adopted_after_pair_fallback")),
    ({"source_buckets_adopted": True}, ("adopt", "source_buckets_adopted")),
    ({"full_build": True, "active_transfer_delta_rejected": True, "pair_delta_fallback": True},
     ("publish", "published_after_active_delta_rejection")),
    ({"progressive_delta_applied": True, "pair_delta_fallback": True}, ("publish", "published_after_pair_fallback")),
    ({"full_build": True}, ("publish", "published")),
    ({"active_delta_authorization_rejected": True, "pair_delta_fallback": True}, ("reject", "active_delta_rejected")),
    ({"pair_delta_fallback": True}, ("reject", "pair_delta_fallback")),
    ({"joint_final": False, "publication_required": False}, ("no_op", "joint_not_final")),
    ({"publication_required": False, "unknown_overlay_after_count": 2}, ("no_op", "comparison_proven_noop")),
    ({"unknown_overlay_after_count": 2}, ("no_op", "unknown_overlay_retained")),
    ({}, ("no_op", "no_change")),
])
def test_settled_scan_outcome_uses_the_committed_route(facts, changes, result):
    assert settled_scan_outcome(replace(facts, **changes)) == result


def test_authority_stamp_keeps_monotonic_identity_and_caller_version_policy():
    snapshot = {"local_scan_generation": 5, "remote_scan_generation": 8, "outcome": "adopt"}
    persisted = {"publication_id": 9, "model_version": 14}
    stamped = stamp_scan_authority_snapshot(snapshot, 2, persisted, None, retain_model_version=True)
    assert stamped == {**snapshot, "publication_id": 10, "model_version": 14}
    assert stamp_scan_authority_snapshot(snapshot, -1, persisted, True)["model_version"] == 0
    lockless = stamp_scan_authority_snapshot(snapshot, 2, {}, 15)
    assert lockless == {**snapshot, "publication_id": 3, "model_version": 15}
    assert tuple(stamped) == (*snapshot, "publication_id", "model_version")


def test_durable_envelope_uses_settled_facts_and_returned_identity(facts):
    local = ScanSidePublication(6, True, True, 2, 1, 0)
    remote = ScanSidePublication(9, False, False, 2, 0, 1)
    publication = SettledScanPublication.decide(
        replace(facts, detached_local_adopted=True, staged_pair_count=2), local, remote,
    )
    canonical = publication.snapshot()
    assert canonical["staged_bucket_count"] == canonical["adopted_bucket_count"] == 1
    standing = stamp_scan_authority_snapshot({**canonical, "reason": "custom caller value"}, 3, {}, 17)
    record = Mock()
    record_settled_scan_authority(
        publication, standing, local_result=None, remote_result=None, local_process=None, remote_process=None,
        recovery_gates={"ready": 1}, record=record, logger=None,
    )
    authority, recovery = [call.kwargs for call in record.call_args_list]
    details = authority["details"]
    assert tuple(details)[:9] == (
        "final", "full", "local_final", "remote_final", "local_full", "remote_full",
        "scanned_pair_count", "completed_pair_count", "unknown_pair_count",
    )
    assert tuple(details)[-4:] == ("publication_id", "model_version", "local_scan_generation", "remote_scan_generation")
    assert details["reason"] == "detached_local_addition_adopted"
    assert recovery["details"] == {
        "gates": {"ready": 1}, "publication_id": 4, "model_version": 17,
        "local_scan_generation": 6, "remote_scan_generation": 9,
    }
    assert recovery["corr_id"] == authority["corr_id"] == authority["flow_id"]
