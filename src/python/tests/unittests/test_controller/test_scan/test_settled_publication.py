"""The settled scan transaction binds current coverage and publication identity."""

from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from controller.scan.authority_state import QueueScanObservations, ScanAuthorityState
from controller import Controller
from controller.scan.publication import JointScanPublication, scan_side_publication
from controller.scan.reconciliation import ReconciledScan
from controller.scan.scanner_process import ScannerResult
from controller.scan.settled_publication import (
    ScanModelCommit, ScanPublicationBaseline, SettledScanWave, publish_settled_scan, settle_scan,
)


def _wave(*, generation=8, overlay=frozenset({"peer"}), result=True):
    local = ScannerResult(
        datetime.now(), [], scanned_path_pair_ids={"selected", "peer"}, completed_path_pair_ids={"selected"},
        unknown_path_pair_ids={"peer"}, generation=generation, is_progress=True, is_scan_final=False,
    ) if result else None
    plan = JointScanPublication(
        final=False, comparison_proven=True, required=True, first_partial=False,
        partial=True, allowed=True, local_noop_completion_pairs=frozenset(),
    )
    reconciled = ReconciledScan(
        plan, [], [], {"peer"}, {("selected", "root")}, {("selected", "root")}, set(),
    )
    return SettledScanWave(local, None, reconciled, overlay, frozenset({"selected"}))


def _controller(*, model_lock=None, unknown_reader=None):
    return SimpleNamespace(
        _Controller__model_lock=model_lock,
        _Controller__model=SimpleNamespace(version=3),
        _Controller__model_builder=SimpleNamespace(unknown_local_path_pair_ids_snapshot=unknown_reader),
        _Controller__scan_authority_publication_id=4,
        _Controller__scan_authority_snapshot={"publication_id": 8, "model_version": 2, "remote_scan_generation": 6},
        _Controller__reconciled_local_path_pair_ids={"selected", "peer"},
        _Controller__progressive_joint_authoritative=False,
    )


def test_current_progressive_publication_uses_exact_overlay_and_atomic_production_receipt():
    reader = Mock(side_effect=[{"peer"}, AssertionError("progressive publication reread the Builder's overlay")])
    controller = _controller(unknown_reader=reader)
    controller.scan_authority = ScanAuthorityState(
        lambda: controller._Controller__model_lock, lambda: controller._Controller__model,
        intents=lambda: {}, observations=QueueScanObservations(lambda: False, lambda: False, Mock(), Mock(), Mock()),
    )
    controller.scan_authority.snapshot = controller._Controller__scan_authority_snapshot
    controller.scan_authority.local = set(controller._Controller__reconciled_local_path_pair_ids)
    before = ScanPublicationBaseline.capture(controller)
    controller._Controller__progressive_joint_authoritative = True
    controller.scan_authority.local.add("late")
    controller._Controller__progressive_local_scan_state = SimpleNamespace(
        final_comparison_proven_pairs=lambda: {"selected", "peer"},
    )
    controller._Controller__progressive_remote_scan_state = SimpleNamespace(
        final_comparison_proven_pairs=lambda: {"peer", "late"},
    )
    acquisitions = []

    @contextmanager
    def lock():
        # A newer standing receipt appeared after this cycle took its baseline.
        controller.scan_authority.snapshot = {"publication_id": 12, "model_version": 23}
        controller._Controller__model = SimpleNamespace(version=29)
        acquisitions.append("entered")
        yield
        acquisitions.append("released")

    controller._Controller__model_lock = lock()
    publication = publish_settled_scan(
        controller, before, _wave(overlay=frozenset({"peer", "late"})),
        ScanModelCommit(model="full", active_rejection="authorization"), legacy_model=SimpleNamespace(version=1),
    )
    assert acquisitions == ["entered", "released"]
    reader.assert_called_once_with()
    assert publication.changed
    assert publication.unknown_local == {"peer", "late"}
    assert publication.effective_local_reconciled == {"selected"}
    assert publication.decision.facts.unknown_overlay_before_count == 1
    assert publication.decision.facts.unknown_overlay_current_count == 1
    assert publication.decision.facts.unknown_overlay_after_count == 2
    assert publication.decision.facts.comparison_proven_count == 3
    assert publication.snapshot["reason"] == "published_after_active_delta_rejection"
    assert (publication.snapshot["publication_id"], publication.snapshot["model_version"]) == (13, 29)
    assert (publication.snapshot["local_scan_generation"], publication.snapshot["remote_scan_generation"]) == (8, 6)
    assert controller.scan_authority.snapshot == publication.snapshot
    with pytest.raises(TypeError):
        publication.snapshot["final"] = True
    controller.scan_authority.snapshot = {}
    assert publication.snapshot["publication_id"] == 13


def test_session_reset_renews_identity_without_semantic_change_and_idle_does_not_publish():
    controller = _controller()
    commit = ScanModelCommit()
    first = publish_settled_scan(
        controller, ScanPublicationBaseline.capture(controller), _wave(), commit,
        legacy_model=controller._Controller__model,
    )
    assert first.snapshot["remote_scan_generation"] == 6
    controller._Controller__progressive_remote_scan_session_changed = True
    before = ScanPublicationBaseline.capture(controller)
    second = publish_settled_scan(controller, before, _wave(generation=9), commit, legacy_model=controller._Controller__model)
    assert not second.changed
    assert second.snapshot["publication_id"] == first.snapshot["publication_id"] + 1
    assert (second.snapshot["local_scan_generation"], second.snapshot["remote_scan_generation"]) == (9, 0)

    publisher = Mock(side_effect=AssertionError("idle update tried to publish"))
    controller._publish_scan_authority_snapshot = publisher
    assert publish_settled_scan(
        controller, before, _wave(result=False), replace(commit, detached_local="pending"),
        legacy_model=controller._Controller__model,
    ) is None
    publisher.assert_not_called()


@pytest.mark.parametrize(("locked", "publication_id"), [(True, 9), (False, 5)])
def test_legacy_publisher_reuses_the_existing_identity_and_overlay_rules(locked, publication_id):
    controller = _controller()
    lock_held = False

    @contextmanager
    def lock():
        nonlocal lock_held
        lock_held = True
        try:
            yield
        finally:
            lock_held = False

    class LegacyModel:
        @property
        def version(self):
            assert lock_held is locked
            return 7

    if locked:
        controller._Controller__model_lock = lock()
    before = ScanPublicationBaseline.capture(controller)
    publication = publish_settled_scan(
        controller, before, _wave(overlay=None), ScanModelCommit(), legacy_model=LegacyModel(),
    )
    assert (publication.snapshot["publication_id"], publication.snapshot["model_version"]) == (publication_id, 7)
    assert publication.unknown_local == {"peer"}
    assert publication.effective_local_reconciled == {"selected"}


def test_detached_local_adoption_can_publish_without_a_new_scanner_result():
    controller = _controller(unknown_reader=lambda: {"peer"})
    before = ScanPublicationBaseline.capture(controller)
    publication = publish_settled_scan(
        controller, before, _wave(result=False), ScanModelCommit(detached_local="adopted"),
        legacy_model=controller._Controller__model,
    )
    assert (publication.snapshot["outcome"], publication.snapshot["reason"]) == (
        "adopt", "detached_local_addition_adopted",
    )
    assert publication.snapshot["staged_bucket_count"] == publication.snapshot["adopted_bucket_count"] == 1


def test_detached_publication_keeps_adopted_uncertainty_and_owns_its_receipt():
    wave = _wave()
    before = ScanPublicationBaseline({}, frozenset(), frozenset(), False)
    side = scan_side_publication(None, None, progressive=True, previous_generation=0, session_changed=False)
    receipt = {}

    def publish(payload):
        receipt.update(payload)
        return receipt

    def unexpected_read():
        pytest.fail("the adopted progressive overlay must be used directly")

    result = settle_scan(
        before, wave, ScanModelCommit(pair="adopted"), local=side, remote=side,
        joint_authoritative=True, local_reconciled=frozenset({"peer", "selected"}),
        uncertainty_reader=unexpected_read, comparison_count=2, publish=publish,
    )
    receipt.clear()
    assert result.snapshot["reason"] == "pair_delta_adopted"
    assert result.snapshot["comparison_proven_count"] == 2
    assert result.effective_local_reconciled == {"selected"}
    with pytest.raises(TypeError):
        result.snapshot["reason"] = "mutated"
