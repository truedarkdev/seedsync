"""Exercise the child recovery registry without controller or scanner fixtures."""

import json
from unittest.mock import patch

from controller import retirement_journal
from controller.native_child_placement import (
    DamagedNativeRoot, NativeChildAttempt, NativeChildInventoryChange, NativeChildPlacement, NativeChildRecovery,
    NativeChildScanFence, NativeChildScope, NativeChildStep,
)


def _record(scope):
    return {
        "version": 4, "phase": "intent", "context": [scope.file_id], "source": "stage", "destination": "final",
        "claim": None, "source_identity": [], "source_snapshot": None, "final_snapshot": "",
        "root_authority": {}, "directories": {},
    }


def test_native_inventory_only_reads_pending_markers_and_keeps_live_ownership(tmp_path):
    scope = NativeChildScope("pair-a", "root/léaf.bin")
    marker = tmp_path / scope.marker_name
    marker.write_text(json.dumps(_record(scope)), encoding="utf-8")
    (tmp_path / retirement_journal.marker_name(scope.file_id)).write_text("legacy history", encoding="utf-8")
    recovery = NativeChildRecovery[object]()
    permit = object()
    live = NativeChildAttempt(scope, authority=permit)
    recovery.register(live)

    with patch.object(retirement_journal, "read", wraps=retirement_journal.read) as read:
        assert recovery.refresh_inventory(str(tmp_path / "settings.cfg"), 0) is NativeChildInventoryChange.NONE
        read.assert_called_once_with(str(marker))
        recovery.refresh_inventory(str(tmp_path / "settings.cfg"), 10)
        assert read.call_count == 1
    assert recovery.find(scope.file_id) is live
    assert recovery.find(scope.file_id).authority is permit


def test_native_inventory_recovers_from_an_unavailable_directory(tmp_path):
    directory = tmp_path / "config"
    config = str(directory / "settings.cfg")
    recovery = NativeChildRecovery[object]()
    assert recovery.refresh_inventory(config, 0) is NativeChildInventoryChange.UNAVAILABLE
    assert recovery.inventory_unavailable
    assert recovery.refresh_inventory(config, 1) is NativeChildInventoryChange.NONE
    assert recovery.inventory_unavailable
    directory.mkdir()
    recovery.refresh_inventory(config, 1.5)
    assert recovery.inventory_unavailable
    recovery.refresh_inventory(config, 2)
    assert not recovery.inventory_unavailable and recovery.rescan_due(2)


def test_damaged_native_marker_fences_only_its_root_and_rebounds_scanner_session(tmp_path):
    scope = NativeChildScope("pair-a", "root/leaf.bin")
    wrong_scope = NativeChildScope("pair-b", "root/leaf.bin")
    root = DamagedNativeRoot(scope.pair_id, scope.root)
    same_name_other_pair = DamagedNativeRoot(wrong_scope.pair_id, wrong_scope.root)
    marker = tmp_path / scope.marker_name
    marker.write_text(json.dumps(_record(wrong_scope)), encoding="utf-8")
    config = str(tmp_path / "settings.cfg")
    recovery = NativeChildRecovery[object]()
    assert recovery.refresh_inventory(config, 0) is NativeChildInventoryChange.DAMAGED
    assert not recovery.has_attempts()
    assert list(recovery.unfenced_damage((same_name_other_pair, root))) == [root]

    scanner = object()
    recovery.install_damage_fence(root, NativeChildScanFence(scanner, "first-session", 4))
    assert list(recovery.expired_damage_fences(scanner, "first-session")) == []
    assert list(recovery.unfenced_damage((root,))) == []

    # Scan-token namespaces reset on a new session. The old token must not
    # suppress a fresh root invalidation or be sent to the replacement session.
    assert list(recovery.expired_damage_fences(scanner, "next-session")) == []
    assert list(recovery.unfenced_damage((root,))) == [root]
    recovery.install_damage_fence(root, NativeChildScanFence(scanner, "next-session", 9))
    marker.write_text(json.dumps(_record(scope)), encoding="utf-8")
    assert recovery.refresh_inventory(config, 0.9) is NativeChildInventoryChange.NONE
    assert recovery.find(scope.file_id) is None
    assert recovery.refresh_inventory(config, 1) is NativeChildInventoryChange.NONE
    assert recovery.find(scope.file_id).scope == scope and recovery.rescan_due(1)
    assert list(recovery.expired_damage_fences(scanner, "next-session")) == [(root, 9)]
    assert not recovery.has_damage_fences()


def test_native_attempt_retry_and_overlap_use_the_exact_live_owner(tmp_path):
    scope = NativeChildScope("pair-a", "root/leaf.bin")
    source, final = str(tmp_path / "stage" / scope.child), str(tmp_path / "final" / scope.child)
    roots = str(tmp_path / "stage"), str(tmp_path / "final")
    binding = retirement_journal.NativeRenameBinding(str(tmp_path / scope.marker_name), [scope.file_id], source, final, roots)
    move = NativeChildPlacement(binding)
    attempt = NativeChildAttempt(scope, placement=move)
    recovery = NativeChildRecovery[object]()
    recovery.register(attempt)
    assert attempt.bind_current(binding) is None and attempt.placement is move
    assert attempt.bind_current(None) is NativeChildStep.RETRY
    assert attempt.retry(6) and attempt.retry_at == 7
    assert not attempt.retry(8) and attempt.retry_at == 9
    assert recovery.overlaps(final, str(tmp_path / "unrelated"))
    assert not recovery.overlaps(final, str(tmp_path / "unrelated"), ignore=move)
    assert not recovery.overlaps(str(tmp_path / "stage" / "other"), str(tmp_path / "final" / "other"))
