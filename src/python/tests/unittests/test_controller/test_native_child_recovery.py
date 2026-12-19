"""Exercise the child recovery registry without controller or scanner fixtures."""

import errno
import json
import logging
import os
import stat
import sys
from concurrent.futures import Future
from contextlib import ExitStack
from dataclasses import replace
from datetime import datetime
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from controller import child_placement, native_child_placement, retirement_journal
from controller.child_placement import ChildPlacementAuthority
from controller.controller_persist import ControllerPersist
from controller.placement_boundary import ChildPublicationBoundary, PlacementControls, PlacementFence
from controller.placement_commands import PlacementCommandScope
from controller.move_copy_ownership import MoveCopyAttempt
from controller.native_child_placement import (
    NativeChildAttempt, NativeChildInventoryChange, NativeChildPlacement, NativeChildRecovery,
    NativeChildRuntime, NativeChildScanFence, NativeChildScope, NativeChildStep,
)
from controller.private_move_copy import PrivateMoveCopy
from controller.scan import ScannerResult
from system import SystemFile


def test_retirement_scan_coalesces_new_requests_onto_the_replacement_scanner():
    entered, release, wake = Event(), Event(), Event()
    requests = []

    def hold(*target):
        requests.append(("old", target))
        entered.set()
        assert release.wait(2)

    old = SimpleNamespace(session_token="old", force_scan=hold)
    current = SimpleNamespace(
        session_token="new", force_scan=lambda *target: requests.append(("new", target)),
    )
    recovery = NativeChildRecovery(wake.set)
    try:
        recovery.request_rescan("pair-a")
        assert recovery.poll_rescan(old, 1)
        assert entered.wait(1)
        recovery.request_rescan("pair-b")
        assert recovery.poll_rescan(current, 2)
        assert requests == [("old", ("pair-a",))]
        release.set()
        assert wake.wait(1)
        wake.clear()
        assert recovery.poll_rescan(current, 3)
        assert wake.wait(1)
        assert recovery.poll_rescan(current, 4)
        assert requests == [("old", ("pair-a",)), ("new", ())]
        recovery.close()
        recovery.request_rescan("pair-a")
        assert recovery.poll_rescan(current, 5)
        assert requests == [("old", ("pair-a",)), ("new", ())]
    finally:
        release.set()
        recovery.close()


@pytest.mark.skipif(sys.platform != "linux", reason="requires native journal sync")
@pytest.mark.parametrize("case", ["ordinary", "missing", "sync-error", "successor", "replaced-parent"])
def test_rejected_native_intent_needs_its_own_checked_unlink(tmp_path, case):
    scope = NativeChildScope("pair-a", "root/leaf.bin")
    stage, final = tmp_path / "stage", tmp_path / "final"
    source, destination = stage / scope.child, final / scope.child
    source.parent.mkdir(parents=True)
    destination.parent.mkdir(parents=True)
    source.write_bytes(b"fixture data")
    original = source.stat()
    paths = tuple(map(str, (stage, final, source, destination)))
    binding = scope.bind(str(tmp_path / "settings.cfg"), "/remote", paths)
    move = NativeChildPlacement(binding)
    ready = Event()
    owner = PrivateMoveCopy(str(tmp_path), ready.set, lambda _: False)
    lane = MoveCopyAttempt(owner, scope.file_id, lambda: True)
    try:
        with ExitStack() as anchors:
            parent = os.open(source.parent, os.O_RDONLY | os.O_DIRECTORY)
            anchors.callback(os.close, parent)
            assert move.prepare(lane, lambda: move.binding.prepare(original), anchored=(paths, anchors))
        assert ready.wait(2)
        assert move.poll() is NativeChildStep.PREPARED
        record = retirement_journal.read(binding.path)
        assert record is not None
        move.reject_rename(OSError(errno.ENOTSUP, "native rename unavailable"))
        assert not move.prepare(lane, lambda: pytest.fail("rejection cannot schedule another intent"))
        assert os.path.samestat(os.fstat(parent), source.parent.stat())
        if case == "missing":
            os.unlink(binding.path)
        if case == "replaced-parent":
            destination.parent.rename(tmp_path / "old-parent")
            destination.parent.mkdir()
        ready.clear()
        if case in ("sync-error", "successor"):
            with patch.object(retirement_journal, "sync_directory", side_effect=OSError(errno.EIO, "sync failed")):
                assert move.clear_rejection() and ready.wait(2)
                with pytest.raises(OSError) as interrupted:
                    move.poll()
                assert interrupted.value.errno == errno.EIO
            assert not os.path.exists(binding.path)
            if case == "successor":
                retirement_journal.write(binding.path, record)
                successor = os.lstat(binding.path)
            ready.clear()
        assert move.clear_rejection() and ready.wait(2)
        if case == "successor":
            with pytest.raises(OSError) as refused:
                move.poll()
            assert refused.value.errno == errno.EAGAIN
            assert retirement_journal.read(binding.path) == record
            assert os.path.samestat(successor, os.lstat(binding.path))
        elif case == "replaced-parent":
            assert move.poll() is NativeChildStep.UNTOUCHED
            assert move.paths is None and move.settled_fallback is None
            assert not os.path.exists(binding.path)
        else:
            assert move.poll() is (NativeChildStep.RETRY if case == "missing" else NativeChildStep.FALLBACK)
            assert not os.path.exists(binding.path)
        assert not destination.exists() and os.path.samestat(original, source.stat())
        assert source.read_bytes() == b"fixture data"
        if case == "replaced-parent":
            with pytest.raises(OSError) as abandoned:
                os.fstat(parent)
            assert abandoned.value.errno == errno.EBADF
        else:
            assert os.path.samestat(os.fstat(parent), source.parent.stat())
    finally:
        owner.close()
        move.close()
    with pytest.raises(OSError) as closed:
        os.fstat(parent)
    assert closed.value.errno == errno.EBADF


@pytest.mark.skipif(sys.platform != "linux", reason="requires native parent descriptors")
def test_duplicate_native_preparation_preserves_the_original_retry_anchors(tmp_path):
    scope = NativeChildScope("pair-a", "root/leaf.bin")
    paths = tuple(str(tmp_path / path) for path in ("stage", "final", "stage/root/leaf.bin", "final/root/leaf.bin"))
    move = NativeChildPlacement(scope.bind(str(tmp_path / "settings.cfg"), "/remote", paths))
    pending, submissions = Future(), []

    def submit(operation):
        submissions.append(operation)
        return pending if len(submissions) == 1 else None

    lane = SimpleNamespace(run_native_child=submit)
    with ExitStack() as first, ExitStack() as duplicate:
        first_fd = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY)
        first.callback(os.close, first_fd)
        duplicate_fd = os.dup(first_fd)
        duplicate.callback(os.close, duplicate_fd)
        assert move.prepare(lane, lambda: pytest.fail("fixture controls the worker result"), anchored=(paths, first))
        try:
            assert not move.prepare(lane, lambda: pytest.fail("duplicate intent submitted"), anchored=(paths, duplicate))
            assert move.poll() is NativeChildStep.WAITING and len(submissions) == 1
            pending.set_exception(OSError(errno.EIO, "unexpected preparation failure"))
            with pytest.raises(OSError, match="unexpected preparation failure"):
                move.poll()
            with pytest.raises(OSError) as closed:
                os.fstat(first_fd)
            assert closed.value.errno == errno.EBADF
            assert os.path.samestat(os.fstat(duplicate_fd), tmp_path.stat())
        finally:
            move.close()


def _record(scope, directory):
    stage, final = str(directory / "stage"), str(directory / "final")
    # Inventory tests parse an association without inspecting either payload.
    source, destination = str(directory / "stage" / scope.child), str(directory / "final" / scope.child)
    return {
        "version": 5 if scope.directory else 4, "phase": "intent",
        "context": [scope.file_id, "/remote", source, destination, [stage, final]],
        "source": source, "destination": destination,
        "claim": None, "source_identity": [1, 2, stat.S_IFDIR if scope.directory else stat.S_IFREG],
        "source_snapshot": "123", "final_snapshot": "123",
        "root_authority": {
            "staging": {"canonical_path": stage, "configured_path": stage, "parents": {}},
            "final": {"canonical_path": final, "configured_path": final, "parents": {}},
        },
        "directories": {},
    }


def _harvest(recovery, config, now, roots=()):
    pending = recovery._inventory
    assert pending is not None
    pending.result.result(timeout=2)
    return recovery.refresh_inventory(config, now, roots)


@pytest.mark.skipif(sys.platform != "linux", reason="requires native directory sync")
@pytest.mark.parametrize(("directory", "aliased"), [(False, False), (True, False), (False, True)])
def test_native_inventory_keeps_original_paths_after_pair_changes(tmp_path, directory, aliased):
    scope = NativeChildScope("pair-a", "root" if directory else "root/leaf.bin")
    stage, final = (tmp_path / name for name in ("old-stage", "old-final"))
    old_stage = stage
    if aliased:
        old_stage.mkdir()
        stage = tmp_path / "stage-alias"
        stage.symlink_to(old_stage, target_is_directory=True)
    source, destination = stage / scope.child, final / scope.child
    original_source = old_stage / scope.child
    source.parent.mkdir(parents=True)
    destination.parent.mkdir(parents=True)
    if directory:
        source.mkdir()
        (source / "file.bin").write_bytes(b"fixture")
        digest = retirement_journal.source_tree_snapshot(str(source), ignore_root_ctime=True).hex()
    else:
        source.write_bytes(b"fixture")
        digest = None
    roots = str(stage), str(final)
    binding = retirement_journal.NativeRenameBinding(
        str(tmp_path / scope.marker_name),
        [scope.file_id, "/remote", str(original_source), str(destination), list(roots)],
        str(source), str(destination), roots, directory,
    )
    prepared = binding.prepare(source.stat(), directory_digest=digest)
    assert prepared.record["version"] == (5 if directory else 4)

    new_stage, new_final = (tmp_path / name for name in ("new-stage", "new-final"))
    new_stage.mkdir()
    new_final.mkdir()
    if aliased:
        stage.unlink()
        stage.symlink_to(new_stage, target_is_directory=True)
    rebound_roots = str(new_stage), str(new_final)
    rebound_paths = str(new_stage / scope.child), str(new_final / scope.child)
    recovery = NativeChildRecovery[object]()
    config = str(tmp_path / "settings.cfg")
    configured = ((scope.pair_id, *rebound_roots), ("alias", str(old_stage), str(final)))
    assert recovery.refresh_inventory(config, 0, configured) is NativeChildInventoryChange.NONE
    recovery._inventory.result.result(timeout=2)
    assert recovery.refresh_inventory(config, 0, configured) is NativeChildInventoryChange.NONE
    assert recovery.overlaps(str(original_source), str(destination))
    assert recovery.unresolved_root(scope.pair_id, scope.child)
    assert not recovery.overlaps(*rebound_paths)
    assert not recovery.unresolved_root(scope.pair_id, "disjoint/file.bin")

    attempt = recovery.find(scope.file_id)
    rebound = retirement_journal.NativeRenameBinding(
        binding.path, [scope.file_id, "/remote", *rebound_paths, list(rebound_roots)],
        *rebound_paths, rebound_roots, directory,
    )
    assert attempt.placement.binding == binding
    assert attempt.bind_current(rebound) is NativeChildStep.RETRY
    ready = Event()
    lane = PrivateMoveCopy(str(tmp_path), ready.set, lambda _: False)
    try:
        runtime = NativeChildRuntime(config, "/remote", *rebound_roots)
        assert attempt.recovery_step(runtime, refreshing=False) is NativeChildStep.IDLE
        attempt.placement.verify(MoveCopyAttempt(lane, scope.file_id, lambda: True), scope, runtime)
        assert ready.wait(2)
        assert attempt.recovery_step(runtime, refreshing=False) is NativeChildStep.RETRY
    finally:
        lane.close()
    assert attempt.placement.binding == binding
    assert original_source.exists() and not destination.exists()
    assert retirement_journal.read(binding.path) == prepared.record


def test_native_inventory_only_reads_pending_markers_and_keeps_live_ownership(tmp_path):
    scope = NativeChildScope("pair-a", "root/léaf.bin")
    marker = tmp_path / scope.marker_name
    marker.write_text(json.dumps(_record(scope, tmp_path)), encoding="utf-8")
    (tmp_path / retirement_journal.marker_name(scope.file_id)).write_text("legacy history", encoding="utf-8")
    recovery = NativeChildRecovery[object]()
    permit = object()
    record = _record(scope, tmp_path)
    live_binding = retirement_journal.NativeRenameBinding(
        str(marker), record["context"], record["source"], record["destination"], tuple(record["context"][4]),
    )
    live = NativeChildAttempt(scope, NativeChildPlacement(live_binding), authority=permit)
    recovery.register(live)

    with patch.object(retirement_journal, "read", wraps=retirement_journal.read) as read:
        config = str(tmp_path / "settings.cfg")
        assert recovery.refresh_inventory(config, 0) is NativeChildInventoryChange.NONE
        assert _harvest(recovery, config, 0) is NativeChildInventoryChange.NONE
        read.assert_called_once_with(str(marker))
        recovery.refresh_inventory(config, 10)
        assert read.call_count == 1
    assert recovery.find(scope.file_id) is live
    assert recovery.find(scope.file_id).authority is permit


def test_native_inventory_does_not_adopt_inconsistent_paths(tmp_path):
    scope = NativeChildScope("pair-a", "root/leaf.bin")
    record = _record(scope, tmp_path)
    record["context"][2] = str(tmp_path / "disjoint" / scope.child)
    (tmp_path / scope.marker_name).write_text(json.dumps(record), encoding="utf-8")
    config = str(tmp_path / "settings.cfg")
    recovery = NativeChildRecovery[object]()
    assert recovery.refresh_inventory(config, 0) is NativeChildInventoryChange.NONE
    assert _harvest(recovery, config, 0) is NativeChildInventoryChange.DAMAGED
    assert recovery.find(scope.file_id) is None
    assert recovery.unresolved_root(scope.pair_id, scope.child)


@pytest.mark.parametrize("directory", [False, True])
def test_bound_native_inventory_reread_keeps_only_its_active_fence(tmp_path, directory):
    scope = NativeChildScope("pair-a", "root" if directory else "root/leaf.bin")
    record = _record(scope, tmp_path)
    marker = tmp_path / scope.marker_name
    marker.write_text(json.dumps(record), encoding="utf-8")
    config = str(tmp_path / "settings.cfg")
    roots = ((scope.pair_id, *record["context"][4]),)
    changed_roots = ((scope.pair_id, str(tmp_path / "changed-stage"), str(tmp_path / "changed-final")),)
    recovery = NativeChildRecovery[object]()
    recovery.refresh_inventory(config, 0, roots)
    assert _harvest(recovery, config, 0, roots) is NativeChildInventoryChange.NONE
    owner = recovery.find(scope.file_id)

    entered, release = Event(), Event()
    read = retirement_journal.read

    def held_read(path):
        entered.set()
        assert release.wait(2)
        return read(path)

    with patch.object(native_child_placement, "_inventory_backing_roots", return_value=None), \
            patch.object(retirement_journal, "read", side_effect=held_read):
        recovery.refresh_inventory(config, 1, changed_roots)
        try:
            assert entered.wait(1)
            assert recovery.overlaps(record["source"], record["destination"])
            assert recovery.unresolved_root(scope.pair_id, scope.child)
            assert recovery.unresolved_root(scope.pair_id, "root/sibling.bin") is directory
            assert not recovery.unresolved_root("pair-b", "independent.bin")
            assert not recovery.withhold_local_scan()
        finally:
            release.set()
        assert _harvest(recovery, config, 1, changed_roots) is NativeChildInventoryChange.NONE
    assert recovery.find(scope.file_id) is owner


@pytest.mark.parametrize(("read_failed", "damaged_sibling"), [(False, False), (True, False), (True, True)])
def test_native_inventory_read_does_not_restore_retired_owner(tmp_path, read_failed, damaged_sibling):
    scope = NativeChildScope("pair-a", "root/leaf.bin")
    record = _record(scope, tmp_path)
    marker = tmp_path / scope.marker_name
    marker.write_text(json.dumps(record), encoding="utf-8")
    config = str(tmp_path / "settings.cfg")
    recovery = NativeChildRecovery[object]()
    recovery.refresh_inventory(config, 0)
    assert _harvest(recovery, config, 0) is NativeChildInventoryChange.NONE
    assert recovery.find(scope.file_id) is not None

    if damaged_sibling:
        sibling = NativeChildScope(scope.pair_id, "root/sibling.bin")
        (tmp_path / sibling.marker_name).write_text("unreadable sibling receipt", encoding="utf-8")

    entered, release = Event(), Event()
    read = retirement_journal.read

    def hold_completed_read(path):
        if path != str(marker):
            return read(path)
        result = read(path)
        entered.set()
        assert release.wait(2)
        if read_failed:
            raise OSError(errno.EAGAIN, "receipt changed during read", path)
        return result

    changed = ((scope.pair_id, str(tmp_path / "other-stage"), str(tmp_path / "other-final")),)
    with patch.object(retirement_journal, "read", side_effect=hold_completed_read):
        recovery.refresh_inventory(config, 1, changed)
        try:
            assert entered.wait(1)
            marker.unlink()
            recovery.release(scope.file_id)
        finally:
            release.set()
        expected = NativeChildInventoryChange.DAMAGED if damaged_sibling else NativeChildInventoryChange.NONE
        assert _harvest(recovery, config, 1, changed) is expected
    assert recovery.find(scope.file_id) is None
    assert not recovery.overlaps(record["source"], record["destination"])
    assert recovery.unresolved_root(scope.pair_id, "root/sibling.bin") is damaged_sibling


def test_native_inventory_keeps_unbound_paths_fenced_after_launch_failure(tmp_path):
    scope = NativeChildScope("pair-a", "root/leaf.bin")
    (tmp_path / scope.marker_name).write_text(json.dumps(_record(scope, tmp_path)), encoding="utf-8")
    config = str(tmp_path / "settings.cfg")
    recovery = NativeChildRecovery[object]()
    with patch.object(native_child_placement.Thread, "start", side_effect=RuntimeError("busy fixture")):
        assert recovery.refresh_inventory(config, 0) is NativeChildInventoryChange.UNAVAILABLE
    assert recovery.unresolved_root(scope.pair_id, scope.child)
    assert recovery.withhold_local_scan()

    recovery.refresh_inventory(config, 1)
    assert _harvest(recovery, config, 1) is NativeChildInventoryChange.NONE
    assert recovery.find(scope.file_id) is not None
    assert not recovery.withhold_local_scan()


def test_native_inventory_fences_a_record_that_disagrees_with_its_bound_owner(tmp_path):
    scope = NativeChildScope("pair-a", "root/leaf.bin")
    marker = tmp_path / scope.marker_name
    config = str(tmp_path / "settings.cfg")
    original = _record(scope, tmp_path)
    marker.write_text(json.dumps(original), encoding="utf-8")
    recovery = NativeChildRecovery[object]()
    recovery.refresh_inventory(config, 0)
    assert _harvest(recovery, config, 0) is NativeChildInventoryChange.NONE
    owner = recovery.find(scope.file_id)

    other = _record(scope, tmp_path / "other")
    marker.write_text(json.dumps(other), encoding="utf-8")
    changed = ((scope.pair_id, *other["context"][4]),)
    with patch.object(native_child_placement, "_inventory_backing_roots", return_value=None):
        recovery.refresh_inventory(config, 1, changed)
        assert _harvest(recovery, config, 1, changed) is NativeChildInventoryChange.DAMAGED
    assert recovery.find(scope.file_id) is owner
    assert recovery.overlaps(original["source"], original["destination"])
    assert recovery.withhold_local_scan()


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


def test_damaged_native_marker_fences_only_its_root_and_rebounds_scanner_session(tmp_path, monkeypatch):
    scope = NativeChildScope("pair-a", "root/leaf.bin")
    wrong_scope = NativeChildScope("pair-b", "root/leaf.bin")
    layouts = (("pair-a", "/stage-a", "/final-a"), ("pair-b", "/stage-b", "/final-b"))
    monkeypatch.setattr(native_child_placement, "_inventory_backing_roots", lambda _: layouts)
    marker = tmp_path / scope.marker_name
    marker.write_text(json.dumps(_record(wrong_scope, tmp_path)), encoding="utf-8")
    config = str(tmp_path / "settings.cfg")
    recovery = NativeChildRecovery[object]()
    assert recovery.refresh_inventory(config, 0) is NativeChildInventoryChange.NONE
    assert _harvest(recovery, config, 0) is NativeChildInventoryChange.DAMAGED
    assert not recovery.has_attempts()
    roots = [SystemFile(scope.root, 0, True), SystemFile(wrong_scope.root, 0, True)]
    roots[0].path_pair_id, roots[1].path_pair_id = scope.pair_id, wrong_scope.pair_id
    events = [ScannerResult(datetime.now(), roots)]
    scanner = SimpleNamespace(session_token="first-session", generation=2)
    begin, finish = Mock(side_effect=(4, 9)), Mock()
    assert recovery.guard_local_scan(scanner, events, begin, finish) is events
    assert recovery.guard_local_scan(scanner, events, begin, finish) is events
    begin.assert_called_once_with(scope.root, scope.pair_id, 2)
    finish.assert_not_called()

    # Scan-token namespaces reset on a new session. The old token must not
    # suppress a fresh root invalidation or be sent to the replacement session.
    scanner.session_token, scanner.generation = "next-session", 3
    assert recovery.guard_local_scan(scanner, events, begin, finish) is events
    assert begin.call_count == 2
    begin.assert_called_with(scope.root, scope.pair_id, 3)
    finish.assert_not_called()
    marker.write_text(json.dumps(_record(scope, tmp_path)), encoding="utf-8")
    assert recovery.refresh_inventory(config, 0.9) is NativeChildInventoryChange.NONE
    assert recovery.find(scope.file_id) is None
    assert recovery.refresh_inventory(config, 1) is NativeChildInventoryChange.NONE
    assert _harvest(recovery, config, 1) is NativeChildInventoryChange.NONE
    assert recovery.find(scope.file_id).scope == scope and recovery.rescan_due(1)
    assert recovery.guard_local_scan(scanner, events, begin, finish) is events
    assert recovery.guard_local_scan(scanner, events, begin, finish) is events
    finish.assert_called_once_with(scope.root, scope.pair_id, 9, False)


def test_damaged_native_inventory_withholds_local_scans_when_backing_scope_is_unknown(tmp_path):
    scope = NativeChildScope("pair-a", "root/leaf.bin")
    marker = tmp_path / scope.marker_name
    marker.write_text("damaged receipt", encoding="utf-8")
    config = str(tmp_path / "settings.cfg")
    recovery = NativeChildRecovery[object]()
    recovery.refresh_inventory(config, 0)
    assert _harvest(recovery, config, 0) is NativeChildInventoryChange.DAMAGED
    assert recovery.withhold_local_scan() and recovery.unresolved_root("pair-b", "other")

    marker.write_text(json.dumps(_record(scope, tmp_path)), encoding="utf-8")
    recovery.refresh_inventory(config, 1)
    assert _harvest(recovery, config, 1) is NativeChildInventoryChange.NONE
    assert not recovery.withhold_local_scan() and recovery.rescan_due(1)
    assert recovery.find(scope.file_id).scope == scope


def test_native_inventory_fences_named_roots_before_read_and_ignores_stale_generation(tmp_path):
    directory = tmp_path / "new"
    directory.mkdir()
    scope = NativeChildScope("pair-a", "root/leaf.bin")
    next_scope = NativeChildScope("pair-b", "root/leaf.bin")
    marker = tmp_path / scope.marker_name
    marker.write_text(json.dumps(_record(scope, tmp_path)), encoding="utf-8")
    (directory / next_scope.marker_name).write_text(json.dumps(_record(next_scope, directory)), encoding="utf-8")
    config = str(tmp_path / "settings.cfg")
    next_config = str(directory / "settings.cfg")
    recovery = NativeChildRecovery[object]()
    entered, release = Event(), Event()
    read = retirement_journal.read
    layouts = (("pair-a", "/final-a/incomplete", "/final-a"),
               ("pair-b", "/stage-b", "/final-b"), ("alias", "/other-stage", "/final-a"))

    def held_read(path):
        if path == str(marker):
            entered.set()
            assert release.wait(2)
        return read(path)

    with patch.object(native_child_placement, "_inventory_backing_roots", return_value=layouts), \
            patch.object(retirement_journal, "read", side_effect=held_read):
        recovery.refresh_inventory(config, 0)
        try:
            assert entered.wait(1)
            old = recovery._inventory
            assert recovery.refresh_inventory(config, 0) is NativeChildInventoryChange.NONE
            assert not recovery.inventory_unavailable
            assert recovery.unresolved_root(scope.pair_id, scope.child)
            assert not recovery.unresolved_root(scope.pair_id, "other")
            assert not recovery.unresolved_root(next_scope.pair_id, next_scope.child)
            assert recovery.unresolved_root("alias", scope.child)
            assert recovery.unresolved_root(scope.pair_id, "incomplete/" + scope.child)
            assert recovery.unresolved_root(scope.pair_id, "incomplete")
            assert not recovery.has_attempts()
            recovery.refresh_inventory(next_config, 1)
            assert recovery.inventory_unavailable and recovery._inventory is old
            recovery.refresh_inventory(config, 1)
            assert old.cancelled.is_set() and recovery._inventory is old
            recovery.refresh_inventory(next_config, 1)
        finally:
            release.set()
        old.result.result(timeout=2)
        recovery.refresh_inventory(next_config, 1)
        assert _harvest(recovery, next_config, 1) is NativeChildInventoryChange.NONE
    assert recovery.find(scope.file_id) is None
    assert recovery.find(next_scope.file_id).scope == next_scope
    assert recovery.rescan_due(1)


def test_native_inventory_close_does_not_wait_or_adopt_a_held_read(tmp_path):
    scope = NativeChildScope("pair-a", "root/leaf.bin")
    (tmp_path / scope.marker_name).write_text(json.dumps(_record(scope, tmp_path)), encoding="utf-8")
    config = str(tmp_path / "settings.cfg")
    entered, release = Event(), Event()
    wakes = []
    recovery = NativeChildRecovery[object](lambda: wakes.append(None))
    read = retirement_journal.read

    def held_read(path):
        entered.set()
        assert release.wait(2)
        return read(path)

    with patch.object(retirement_journal, "read", side_effect=held_read):
        recovery.refresh_inventory(config, 0)
        try:
            assert entered.wait(1)
            pending = recovery._inventory
            assert len(wakes) == 1
            recovery.close()
            assert not pending.result.done()
        finally:
            release.set()
        pending.result.result(timeout=2)
        assert recovery.refresh_inventory(config, 1) is NativeChildInventoryChange.NONE
    assert not recovery.has_attempts() and len(wakes) == 1


def test_native_attempt_retry_and_overlap_use_the_exact_live_owner(tmp_path):
    scope = NativeChildScope("pair-a", "root/leaf.bin")
    source, final = str(tmp_path / "stage" / scope.child), str(tmp_path / "final" / scope.child)
    roots = str(tmp_path / "stage"), str(tmp_path / "final")
    binding = retirement_journal.NativeRenameBinding(
        str(tmp_path / scope.marker_name), [scope.file_id, "/remote", source, final, list(roots)], source, final, roots,
    )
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


def _recovery_attempt(tmp_path, pair="pair-a"):
    scope = NativeChildScope(pair, "root/leaf.bin")
    runtime = NativeChildRuntime(str(tmp_path / "settings.cfg"), "/remote", str(tmp_path / "stage"), str(tmp_path / "final"))
    binding = runtime.binding(scope)
    assert binding is not None
    return NativeChildAttempt(scope, NativeChildPlacement(binding))


def test_recovery_route_reuses_its_reservation_when_the_copy_lane_becomes_available(tmp_path):
    attempt = _recovery_attempt(tmp_path)
    runtime = NativeChildRuntime(str(tmp_path / "settings.cfg"), "/remote", str(tmp_path / "stage"), str(tmp_path / "final"))
    reserve = Mock(return_value=object())
    assert attempt.route_recovery(runtime, None, reserve, refreshing=False) is NativeChildStep.RETRY
    reserve.assert_called_once_with(attempt.scope.file_id)
    copied = Future()
    lane = SimpleNamespace(run_native_child=Mock(return_value=copied))
    copies = SimpleNamespace(child_attempt=Mock(return_value=lane))
    assert attempt.route_recovery(runtime, copies, reserve, refreshing=False) is NativeChildStep.WAITING
    copies.child_attempt.assert_called_once_with(attempt.scope.pair_id, attempt.scope.root, attempt.scope.file_id, native=True)
    lane.run_native_child.assert_called_once()
    assert attempt.reservation is reserve.return_value and reserve.call_count == 1


def test_recoverable_attempts_reject_replaced_and_still_admitting_receipts(tmp_path):
    recovery = NativeChildRecovery[ChildPlacementAuthority]()
    current, replaced, parked, peer = (_recovery_attempt(tmp_path, pair) for pair in ("current", "replacement", "parked", "peer"))
    parked.placement.directory_admitting = True
    for attempt in (current, replaced, parked, peer):
        recovery.register(attempt)
    turn = recovery.recoverable_attempts()
    assert next(turn) is current
    successor = _recovery_attempt(tmp_path, replaced.scope.pair_id)
    recovery.register(successor)
    assert list(turn) == [peer]
    assert recovery.find(replaced.scope.file_id) is successor


@pytest.mark.parametrize("outcome,active", [
    (NativeChildStep.WAITING, True), (NativeChildStep.RETRY, False),
    (NativeChildStep.SUPERSEDED, False), (NativeChildStep.PUBLISHED, True),
])
def test_native_settlement_tracks_the_receipt_during_nonblocking_commit(tmp_path, outcome, active):
    move = _recovery_attempt(tmp_path).placement
    receipt = Mock(spec=retirement_journal.NativeRenameReceipt)
    receipt.is_current.return_value = True
    ready = Future()
    ready.set_result(receipt)
    move.verify(SimpleNamespace(run_native_child=lambda _: ready), None, None)
    assert move.poll() is NativeChildStep.VERIFIED
    future = Future()
    operations = []
    lane = SimpleNamespace(run_native_child=lambda op: operations.append(op) or future)
    move.publish_verified(lane, lambda: outcome)
    assert move.settling_live_child()
    future.set_result(operations[0]())
    assert move.settling_live_child() is active
    assert move.poll() is outcome
    if outcome is NativeChildStep.WAITING:
        assert move.settling_live_child() and move.poll() is NativeChildStep.VERIFIED


def test_native_receipt_recheck_retains_the_unharvested_worker(tmp_path):
    scope = NativeChildScope("pair-a", "root/leaf.bin")
    runtime = NativeChildRuntime(str(tmp_path / "settings.cfg"), "/remote", str(tmp_path / "stage"), str(tmp_path / "final"))
    binding = runtime.binding(scope)
    assert binding is not None
    move = NativeChildPlacement(binding)
    receipt, submitted = Future(), []

    def submit(operation):
        submitted.append(operation)
        return receipt if len(submitted) == 1 else None

    lane = SimpleNamespace(run_native_child=submit)
    move.verify(lane, scope, runtime)
    move.verify(lane, scope, runtime)
    assert move.poll() is NativeChildStep.WAITING
    assert len(submitted) == 1
    receipt.set_result(submitted[0]())
    assert move.poll() is NativeChildStep.UNTOUCHED


@pytest.mark.parametrize("provisional,confirmed,previous_final", [
    (True, False, False), (False, False, False), (True, True, False), (False, False, True),
])
def test_native_settlement_rolls_back_only_the_exact_unconfirmed_handoff(tmp_path, provisional, confirmed, previous_final):
    attempt, peer = _recovery_attempt(tmp_path), _recovery_attempt(tmp_path, "pair-b")
    selected, untouched = attempt.scope.file_id, peer.scope.file_id
    attempt.reservation = object()
    recovery = NativeChildRecovery[ChildPlacementAuthority]()
    recovery.register(attempt)
    recovery.register(peer)
    persist = ControllerPersist()
    persist.final_move_succeeded_file_names.add(untouched)
    if previous_final:
        persist.final_move_succeeded_file_names.add(selected)
    persist.downloaded_file_names.add(untouched)
    if not provisional:
        persist.downloaded_file_names.add(selected)
    attempt.offer_projection(persist, lambda: confirmed)
    assert attempt.confirm_projection() is confirmed
    releases, replies = [], []

    def reply(owner, refusal):
        assert recovery.find(selected) is None
        assert releases == [(selected, attempt.reservation)]
        replies.append((owner, refusal.status))

    def settle():
        return child_placement.settle_native_child(
            recovery, attempt, NativeChildStep.HANDOFF_SUPERSEDED, persist, logging.getLogger(__name__),
            reply, lambda *reservation: releases.append(reservation),
        )

    assert settle() is False
    replacement = _recovery_attempt(tmp_path)
    recovery.register(replacement)
    assert settle() is None
    assert replies == [(attempt, 409)]
    assert recovery.find(untouched) is peer and recovery.find(selected) is replacement
    assert persist.final_move_succeeded_file_names == ({untouched, selected} if confirmed or previous_final else {untouched})
    assert persist.downloaded_file_names == ({untouched} if provisional and not confirmed else {untouched, selected})


@pytest.mark.parametrize("case", ["revoked", "confirmed", "superseded", "already-recorded", "consumed"])
def test_provisional_directory_retires_only_the_confirmed_resume_identity(tmp_path, case):
    scope = NativeChildScope("pair", "folder")
    runtime = NativeChildRuntime(str(tmp_path / "settings.cfg"), "/remote", str(tmp_path / "stage"), str(tmp_path / "final"))
    attempt = NativeChildAttempt(scope, NativeChildPlacement(runtime.binding(scope)))
    persist, key = ControllerPersist(), scope.file_id
    original = (100, 1)
    persist.resume_source_identities[key] = original
    if case == "already-recorded":
        persist.final_move_succeeded_file_names.add(key)
    attempt.offer_projection(persist, lambda: case != "revoked", record_markers=case != "already-recorded")
    assert persist.resume_source_identities[key] == original
    if case == "superseded":
        persist.resume_source_identities[key] = (200, 2)
    if case == "consumed":
        persist.resume_source_identities.pop(key)
    if case == "revoked":
        assert not attempt.confirm_projection()
        attempt.revoke_unconfirmed_projection(persist)
        assert key not in persist.final_move_succeeded_file_names
    else:
        assert attempt.confirm_projection()
        assert key in persist.final_move_succeeded_file_names
    if case in ("confirmed", "consumed"):
        assert key not in persist.resume_source_identities
    else:
        assert persist.resume_source_identities[key] == ((200, 2) if case == "superseded" else original)


def test_retry_retains_ownership_and_reports_the_first_custody_failure(tmp_path, caplog):
    attempt = _recovery_attempt(tmp_path)
    recovery = NativeChildRecovery[ChildPlacementAuthority]()
    recovery.register(attempt)
    persist, replies = ControllerPersist(), []

    def reply(owner, refusal):
        assert recovery.find(owner.scope.file_id) is owner
        replies.append((refusal.status, owner.retry_at))

    with patch.object(child_placement, "time", SimpleNamespace(monotonic=lambda: 10)):
        for step in (NativeChildStep.WAITING, NativeChildStep.RETRY, NativeChildStep.RETRY, NativeChildStep.SUPERSEDED):
            assert child_placement.settle_native_child(
                recovery, attempt, step, persist, logging.getLogger(__name__), reply,
                lambda *_: pytest.fail("a pending attempt cannot release its reservation"),
            ) is None
    assert replies == [(500, 0), (500, 11), (409, 11)]
    assert attempt.retry_at == 11
    assert caplog.messages.count("Automatic child retirement awaits verified custody") == 1


def test_confirmed_child_scan_requires_the_exact_recovery_session_and_marker(tmp_path):
    attempt = _recovery_attempt(tmp_path)
    scope = attempt.scope
    scanner = object()

    def current():
        return True

    fence = PlacementFence(PlacementCommandScope(scope.root, scope.child, scope.pair_id), scope.file_id,
                           None, (0, 0), current, None)
    attempt.authority = ChildPlacementAuthority(ChildPublicationBoundary(fence))
    attempt.fence = NativeChildScanFence(scanner, "session", 5)
    assert attempt.confirm_projection()
    scan_guard = child_placement.confirmed_child_scan_guard
    assert scan_guard(attempt, scanner, "session", True, {scope.file_id}) is current
    assert scan_guard(attempt, object(), "session", True, {scope.file_id}) is None
    assert scan_guard(attempt, scanner, "previous", True, {scope.file_id}) is None
    assert scan_guard(attempt, scanner, "session", False, {scope.file_id}) is None
    assert scan_guard(attempt, scanner, "session", True, {_recovery_attempt(tmp_path, "pair-b").scope.file_id}) is None
    attempt.fence = NativeChildScanFence(scanner, "session", None)
    assert scan_guard(attempt, scanner, "session", True, {scope.file_id}) is None


@pytest.mark.skipif(sys.platform != "linux", reason="requires native journal and directory sync")
@pytest.mark.parametrize("change", [None, "regular", "symlink-parent", "configured-root", "leaf", "marker", "runtime", "missing-config"])
def test_native_attempt_checks_settled_receipt_without_resolving_paths_again(tmp_path, change):
    child = "folder/leaf.bin" if change in ("regular", "symlink-parent") else "folder"
    scope = NativeChildScope("pair-a", child)
    stage, final = tmp_path / "stage", tmp_path / "final"
    source, destination = stage / child, final / child
    source.parent.mkdir(parents=True)
    destination.parent.mkdir(parents=True)
    leaf = source
    digest = None
    if scope.directory:
        source.mkdir()
        leaf = source / "leaf.bin"
    leaf.write_bytes(b"fixture")
    if scope.directory:
        digest = retirement_journal.source_tree_snapshot(str(source), ignore_root_ctime=True).hex()
    runtime = NativeChildRuntime(str(tmp_path / "settings.cfg"), "/remote", str(stage), str(final))
    binding = runtime.binding(scope)
    assert binding is not None
    binding.prepare(source.stat(), directory_digest=digest)
    source.rename(destination)
    moved = destination / leaf.name if scope.directory else destination
    original = moved.stat()
    attempt = NativeChildAttempt(scope, NativeChildPlacement(binding))
    ready = Event()
    owner = PrivateMoveCopy(str(tmp_path), ready.set, lambda _: False)
    lane = MoveCopyAttempt(owner, scope.file_id, lambda: True)
    try:
        attempt.placement.verify(lane, scope, runtime)
        assert ready.wait(2)
        settled = retirement_journal.read(binding.path)
        assert settled is not None and settled["phase"] == "settled"
        if change in ("symlink-parent", "configured-root"):
            parent = destination.parent
            moved_parent = parent.with_name("relocated")
            parent.rename(moved_parent)
            parent.symlink_to(moved_parent, target_is_directory=True)
        elif change == "leaf":
            os.utime(moved, ns=(original.st_atime_ns, original.st_mtime_ns + 2_000_000_000))
        elif change == "marker":
            # Replacing a receipt with equal data still changes its inode.
            retirement_journal.write(binding.path, settled)
        elif change == "runtime":
            runtime = replace(runtime, remote="/replacement-remote")
        elif change == "missing-config":
            runtime = replace(runtime, config_path=None)
        with patch.object(NativeChildRuntime, "binding", side_effect=AssertionError("duplicate path resolution")):
            step = attempt.recovery_step(runtime, refreshing=False)
            assert os.path.samestat(original, moved.stat()) and moved.read_bytes() == b"fixture"
            assert retirement_journal.read(binding.path) == settled
            if change in ("runtime", "missing-config"):
                assert step is NativeChildStep.RETRY
            else:
                assert step is NativeChildStep.VERIFIED
                ready.clear()
                attempt.placement.publish_verified(lane, lambda: NativeChildStep.PUBLISHED)
                assert ready.wait(2)
                assert attempt.recovery_step(runtime, refreshing=False) is (
                    NativeChildStep.PUBLISHED if change in (None, "regular") else NativeChildStep.RETRY
                )
            if change in (None, "regular"):
                effects = []

                def launch_effects():
                    effects.append("notified")

                attempt.placement.complete_handoff(lane, launch_effects)
                assert attempt.recovery_step(runtime, refreshing=False) is NativeChildStep.PUBLISHED
                assert retirement_journal.read(binding.path) == settled
                ready.clear()
                attempt.placement.handoff(lane)
                assert ready.wait(2)
                assert attempt.recovery_step(runtime, refreshing=False) is NativeChildStep.HANDED_OFF
                assert retirement_journal.read(binding.path) is None

                ready.clear()
                with patch("controller.private_move_copy.Thread.start", side_effect=RuntimeError("test capacity")):
                    attempt.placement.complete_handoff(lane, launch_effects)
                assert attempt.recovery_step(runtime, refreshing=False) is NativeChildStep.HANDED_OFF
                assert effects == []
                attempt.placement.complete_handoff(lane, launch_effects)
                assert ready.wait(2)
                assert attempt.recovery_step(runtime, refreshing=False) is NativeChildStep.COMPLETED
                attempt.placement.complete_handoff(lane, launch_effects)
                assert attempt.recovery_step(runtime, refreshing=False) is NativeChildStep.COMPLETED
                assert effects == ["notified"]
    finally:
        owner.close()


@pytest.mark.parametrize("directory", [False, True])
@pytest.mark.parametrize("change", [
    "none", "epoch", "scanner", "scan-fence", "reservation", "runtime", "disabled",
    "folder-write", "saved-intent", "queued-stop", "queue-budget", "replaced-attempt", "command",
])
def test_native_publication_permit_rechecks_current_authority(tmp_path, directory, change):
    scope = NativeChildScope("pair-a", "root" if directory else "root/leaf.bin")
    runtime = NativeChildRuntime(str(tmp_path / "settings.cfg"), "/remote", str(tmp_path / "stage"), str(tmp_path / "final"))
    binding = runtime.binding(scope)
    assert binding is not None
    hold = SimpleNamespace(current=True)
    scanner = SimpleNamespace(session_token="scanner-session")
    token = object()
    scan_fence = NativeChildScanFence(scanner, scanner.session_token, 1)
    attempt = NativeChildAttempt(scope, NativeChildPlacement(binding), reservation=token, fence=scan_fence)
    recovery = NativeChildRecovery()
    recovery.register(attempt)
    persist = ControllerPersist()
    fence = PlacementFence(PlacementCommandScope(scope.root, scope.child, scope.pair_id), scope.file_id,
                           3, (0, 0), lambda: hold.current, None)
    permit = child_placement.NativePlacementPublication.capture(
        attempt, runtime, fence, None, refreshing=False, folder_write_pending=False,
    )
    assert isinstance(permit, child_placement.NativePlacementPublication)
    current = child_placement.NativePublicationState(runtime, scanner, token, True, False)
    queued = ()
    if change == "epoch":
        hold.current = False
    elif change == "scanner":
        current = replace(current, scanner=SimpleNamespace(session_token=scanner.session_token))
    elif change == "scan-fence":
        attempt.fence = replace(scan_fence)
    elif change == "reservation":
        current = replace(current, reservation=object())
    elif change == "runtime":
        current = replace(current, runtime=replace(runtime, remote="/replacement"))
    elif change == "disabled":
        current = replace(current, enabled=False)
    elif change == "folder-write":
        current = replace(current, folder_write_pending=True)
    elif change == "saved-intent":
        persist.folder_resume_intents[scope.file_id] = ("/remote/new", scope.file_id)
    elif change == "queued-stop":
        queued = (SimpleNamespace(action=SimpleNamespace(name="STOP"), filename=scope.file_id),)
    elif change == "queue-budget":
        queued = (object(),) * 65
    elif change == "replaced-attempt":
        recovery.register(NativeChildAttempt(scope, NativeChildPlacement(binding)))
    elif change == "command":
        attempt.directory_command = SimpleNamespace()
    controls = PlacementControls(queued, (), (), lambda *_: False)
    recency = []

    outcome = permit.commit(attempt, recovery, persist, current, controls, recency.append)

    if change == "none":
        assert outcome is NativeChildStep.PUBLISHED
        assert attempt.has_projection()
        assert persist.final_move_succeeded_file_names == {scope.file_id}
        assert persist.downloaded_file_names == {scope.file_id}
    else:
        retryable = change in ("folder-write", "queued-stop", "queue-budget")
        assert outcome is (NativeChildStep.SUPERSEDED if directory and not retryable else NativeChildStep.WAITING)
        assert not attempt.has_projection()
        assert not persist.final_move_succeeded_file_names and not persist.downloaded_file_names
    assert not recency


def test_native_directory_permit_defers_verified_proof_and_binds_the_saved_intent(tmp_path):
    scope = NativeChildScope("pair-a", "root")
    runtime = NativeChildRuntime(str(tmp_path / "settings.cfg"), "/remote", str(tmp_path / "stage"), str(tmp_path / "final"))
    binding = runtime.binding(scope)
    assert binding is not None
    command = SimpleNamespace()
    attempt = NativeChildAttempt(scope, NativeChildPlacement(binding), reservation=object(), directory_command=command)
    fence = PlacementFence(PlacementCommandScope(scope.root, scope.child, scope.pair_id), scope.file_id,
                           3, (0, 0), lambda: True, None)
    prior = ("/remote/root", scope.file_id)
    permit = child_placement.NativePlacementPublication.capture(
        attempt, runtime, fence, prior, refreshing=False, folder_write_pending=False,
    )
    assert isinstance(permit, child_placement.NativePlacementPublication)
    assert permit.saved_intent_to_retire(attempt) == prior and attempt.directory_admission_current is None
    attempt.resume_retirement_handled = True
    assert permit.saved_intent_to_retire(attempt) is None
    workers, queued = [], []
    lane = SimpleNamespace()

    def commit(*_):
        pytest.fail("the publication proof was not run in this fixture")

    with patch.object(attempt.placement, "publish_verified", side_effect=lambda *args: workers.append(args)):
        assert permit.submit(attempt, lane, commit, queued) is NativeChildStep.WAITING
        assert not workers
        assert attempt.directory_admission_current is fence.is_current
        assert len(queued) == 1
        queued[0]()
    assert len(workers) == 1 and workers[0][0] is lane
    assert workers[0][1].func is commit and workers[0][1].args == (attempt, permit)
