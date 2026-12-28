from unittest.mock import Mock

import pytest

from controller.pending_completion import PendingCompletions
from controller.pending_folder import (
    FolderEvidence, FolderHandoffs, credit_moving_checkpoint, retains_activity, staged_partial_folders,
)
from system import SystemFile
from model.transfer import TransferKind
from model import Model, ModelFile


@pytest.mark.parametrize("event,expected", [
    ("split", 13), ("reset", 0), ("missing", 8), ("changed", 8), ("wrong_pair", 0),
    ("stop", 0), ("stopped_child", 8), ("collision", 8), ("ancestor_collision", 0),
    ("ambiguous", 8), ("incomplete", 8), ("busy", 0), ("released", 0),
    ("unverified_partial", 11), ("sparse", 11), ("wrong_stage_time", 7),
    ("wrong_total", 11), ("wrong_coverage", 11), ("unknown_coverage", 11),
])
def test_moving_bytes_require_matching_current_scan_evidence(event, expected):
    folder = ModelFile("folder", True)
    source = SystemFile("folder", 20, True)
    local = SystemFile("folder", 13, True)
    folder.path_pair_id = source.path_pair_id = local.path_pair_id = "selected"
    folder.remote_size, folder.local_size = 20, 13
    folder.display_size_total, folder.display_transferred_size = 24, 4
    folder.transferred_size = 0
    folder.final_move_active = event != "released"
    folder.explicitly_stopped = event == "stop"
    folder.current_child_active = event == "busy"
    local.has_staging_collision = event == "ancestor_collision"
    if event == "reset":
        folder.local_size = 0
    if event == "wrong_pair":
        local.path_pair_id = "other"
    for name, total, observed in (("final", 5, 5), ("staged", 6, 6), ("partial", 9, 2)):
        if name == "partial" and event == "sparse":
            observed = total
        leaf = ModelFile(name, False)
        leaf.local_size, leaf.remote_size = observed, total
        leaf.explicitly_stopped = name == "final" and event == "stopped_child"
        leaf.resume_checkpoint_present = name == "partial"
        folder.add_child(leaf)
        source.add_child(SystemFile(name, total, mtime_ns=1))
        item = SystemFile(name, observed, is_staging=name != "final", mtime_ns=1)
        if name == "final":
            if event == "missing":
                continue
            if event == "changed":
                item = SystemFile(name, observed, mtime_ns=2_000_000_000)
            if event == "ambiguous":
                local.add_child(item)
            item.has_staging_collision = event == "collision"
            if event == "incomplete":
                item = item.copy(incomplete=True)
        elif name == "staged" and event == "wrong_stage_time":
            item = SystemFile(name, observed, mtime_ns=2_000_000_000, is_staging=True)
        elif name == "partial":
            item.status_sidecar_ready = event != "unverified_partial"
            if event != "unknown_coverage":
                item.status_sidecar_coverage = (1 if event == "wrong_coverage" else observed,
                                                10 if event == "wrong_total" else total)
        local.add_child(item)
    credit_moving_checkpoint(folder, source, local)
    assert folder.transferred_size == expected
    assert folder.display_transferred_size == 4 + expected
    assert folder.state == ModelFile.State.DEFAULT and not folder.complete_local_coverage
    assert not folder.final_move_succeeded and folder.download_progress is None


@pytest.mark.parametrize("collision", [False, True])
def test_moving_checkpoint_handles_deep_trees_without_recursion(collision):
    root, remote, local = ModelFile("folder", True), SystemFile("folder", 10, True), SystemFile("folder", 7, True)
    root.path_pair_id = remote.path_pair_id = local.path_pair_id = "selected"
    root.final_move_active = True
    root.remote_size, root.local_size, root.transferred_size = 10, 7, 0
    row, source, observed = root, remote, local
    for _ in range(600):
        child, target, entry = ModelFile("x", True), SystemFile("x", 10, True), SystemFile("x", 7, True)
        child.remote_size, child.local_size = 10, 7
        row.add_child(child)
        source.add_child(target)
        observed.add_child(entry)
        row, source, observed = child, target, entry
    observed.has_staging_collision = collision
    leaf = ModelFile("part", False)
    leaf.local_size = leaf.remote_size = 7
    row.add_child(leaf)
    source.add_child(SystemFile("part", 7, mtime_ns=1))
    source.add_child(SystemFile("missing", 3, mtime_ns=1))
    observed.add_child(SystemFile("part", 7, is_staging=True, mtime_ns=1))

    credit_moving_checkpoint(root, remote, local)

    assert root.transferred_size == (0 if collision else 7)
    assert not root.complete_local_coverage and not root.final_move_succeeded


def test_only_positive_absence_of_both_locations_is_conclusive(tmp_path):
    root = ModelFile("folder", True)
    stage, final = tmp_path / "stage", tmp_path / "final"
    resolver = Mock(return_value=("root", "root", stage, final))
    assert FolderEvidence.read(root, None) is FolderEvidence.UNKNOWN
    assert FolderEvidence.read(root, resolver) is FolderEvidence.ABSENT
    final.mkdir()
    assert FolderEvidence.read(root, resolver) is FolderEvidence.UNKNOWN
    stage.mkdir()
    assert FolderEvidence.read(root, resolver) is FolderEvidence.STAGED


@pytest.mark.parametrize("change", ["peer", "timestamp", "partial", "stop", "unchanged"])
def test_scoped_presentation_rechecks_the_current_row(tmp_path, change):
    model = Model()
    current = ModelFile("folder", True)
    current.path_pair_id = "selected"
    current.local_size = 1
    current.remote_size = 10
    current.complete_local_coverage = False
    model.add_file(current)
    resolver = Mock(return_value=("root", "root", tmp_path, tmp_path))
    selected = staged_partial_folders(model, {current.file_id}, lambda _: change != "peer", resolver)
    assert resolver.call_count == int(change != "peer")
    previous = ModelFile("folder", True)
    previous.path_pair_id = current.path_pair_id
    previous.state = ModelFile.State.DOWNLOADING
    previous.remote_size = 10
    previous.transferred_size = 9 if change == "partial" else 10
    if change == "timestamp":
        from datetime import datetime
        previous.remote_modified_timestamp = datetime(2020, 1, 1)
    assert retains_activity(previous, current, FolderEvidence.UNKNOWN, current.file_id in selected,
                            lambda path, pair: change == "stop") is (change == "unchanged")
    assert current.state == ModelFile.State.DEFAULT and not current.complete_local_coverage


@pytest.mark.parametrize("kind", [TransferKind.FOLDER_WORK, TransferKind.MEASURED_FOLDER])
@pytest.mark.parametrize("release", ["root", "pair", "session", "timeout", "discard"])
def test_handoff_only_waits_for_the_retired_scope(kind, release, monkeypatch):
    clock = Mock(return_value=10)
    monkeypatch.setattr("controller.pending_folder.monotonic", clock)
    pending = PendingCompletions([("folder", "selected", None)])
    key = ModelFile.build_file_id("folder", "selected")
    scanner = Mock(session_token="run", generation=4)
    scans = Mock()
    scans.current_root_scan_source_with_proof.return_value = (object(), "run", 4)
    scans.completed_pair_token.return_value = None
    folders = pending.folders
    folders.retire(key, "folder", "selected", (7, kind.value), scanner)
    adopted = Mock(return_value=None)
    assert key in folders
    assert not folders.reconcile("run", 4, scans, adopted)
    # A peer can advance the process generation without refreshing this root.
    assert not folders.reconcile("run", 6, scans, adopted)
    scans.current_root_scan_source_with_proof.assert_called_once_with("selected", "folder")
    assert key in folders
    if release == "root":
        adopted.return_value = object()
        scans.current_root_scan_source_with_proof.return_value = (adopted.return_value, "run", 5)
    elif release == "pair":
        scans.current_root_scan_source_with_proof.return_value = None
        scans.completed_pair_token.return_value = ("run", 6)
    elif release == "session":
        scanner.session_token = "new"
    elif release == "timeout":
        clock.return_value = 70
    else:
        pending.discard(key)
    assert folders.reconcile(scanner.session_token, 6, scans, adopted) is (release != "discard")
    assert key not in folders
    assert not folders.reconcile(scanner.session_token, 6, scans, adopted)


def test_placement_wait_does_not_override_a_live_transfer_or_reset():
    handoffs = FolderHandoffs()
    before = ModelFile("folder", True)
    before.path_pair_id = "selected"
    before.state = ModelFile.State.DOWNLOADING
    before.final_move_active = True
    before.local_size = 70
    current = before.detached_snapshot()
    current.final_move_active = False
    current.local_size = 80
    assert not handoffs.retains_move(before, current)
    handoffs.retire(before.file_id, before.name, "selected", (7, "mirror"),
                    Mock(session_token="run", generation=4))
    assert handoffs.retains_move(before, current)
    for field, value in (("current_child_active", True), ("is_stoppable", True),
                         ("downloading_speed", 10), ("eta", 5), ("local_size", 60),
                         ("state", ModelFile.State.QUEUED)):
        changed = current.detached_snapshot()
        setattr(changed, field, value)
        assert not handoffs.retains_move(before, changed)
    handoffs.discard(before.file_id)
    assert not handoffs.retains_move(before, current)


def test_scan_receipt_cannot_end_activity_while_builder_still_has_the_prior_root():
    from controller.model_builder import ModelBuilder

    key = ModelFile.build_file_id("folder", "selected")
    old = SystemFile("folder", 7, True, is_staging=True)
    updated = SystemFile("folder", 10, True, is_staging=True)
    old.path_pair_id = updated.path_pair_id = "selected"
    builder = ModelBuilder()
    builder.adopt_local_root_scan_sources({key: (old, "run", 4)})
    folders = FolderHandoffs()
    folders.retire(key, "folder", "selected", (7, "mirror"), Mock(session_token="run", generation=4))
    scans = Mock()
    scans.current_root_scan_source_with_proof.return_value = (updated, "run", 5)
    assert not folders.reconcile("run", 5, scans, builder.get_local_source_root)
    assert folders.awaits_scan(key, "staging")
    assert not folders.awaits_scan(key, "final")
    assert not folders.awaits_scan(key, "unknown")
    current = lambda run, generation: builder.has_current_local_root_scan_proof(
        key, run, generation, expected_source=old,
    )
    assert folders.awaits_scan(key, "final", prior_final=current)
    assert not folders.awaits_scan(key, "unknown", prior_final=current)
    builder.adopt_local_root_scan_sources({key: (updated, "run", 5)})
    assert not folders.awaits_scan(key, "final", prior_final=current)
    assert folders.reconcile("run", 5, scans, builder.get_local_source_root)
    assert key not in folders


@pytest.mark.parametrize("job", [None, (-1, "mirror"), (3, "pget"), (3, "unknown")])
def test_unidentified_and_non_folder_transfers_never_extend_activity(job):
    folders = FolderHandoffs()
    folders.retire("folder", "folder", None, job, Mock(session_token="run", generation=4))
    assert "folder" not in folders
