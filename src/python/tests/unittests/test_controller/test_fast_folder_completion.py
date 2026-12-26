"""A folder may finish before a poll sees its job or before its parent retires."""

from dataclasses import replace
import os
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from controller.folder_commands import FolderResumeStore
from controller.model_builder import ModelBuilder
from controller.queue_dispatch_registry import PendingFinalFolderQueue, PendingQueueDispatch
from model import Model, ModelFile
from system import SystemFile
from tests.unittests.test_controller.test_independent_download_updates import _downloads


def test_single_path_queue_receipt_cannot_cross_into_a_configured_pair():
    model = Model()
    root = ModelFile("folder", True)
    model.add_file(root)
    source = SystemFile("folder", 3, True)
    builder = Mock(get_remote_source_root=Mock(return_value=source),
                   has_verified_final_folder_identity=Mock(return_value=True))
    store = FolderResumeStore(None, model, builder, None, SimpleNamespace(pairs={}), None, True, [],
                              SimpleNamespace(requested=False, generation=4), {}, None, None, None)
    dispatch = PendingQueueDispatch(0.0, root.name, None, True, 2)
    receipt = PendingFinalFolderQueue(source, None, 4, acknowledged=True, child_placed=True)
    evidence = dict(reconciled=lambda pair: pair is None, local_proof=lambda *_a, **_kw: (source, "scan", 3),
                    stopped=lambda *_: False)
    assert store.proves_final_queue(root.file_id, dispatch, receipt, **evidence)
    configured = replace(store, paths=SimpleNamespace(pairs={"one": object()}))
    assert not configured.proves_final_queue(root.file_id, dispatch, receipt, **evidence)
    assert not store.proves_final_queue(root.file_id, dispatch, replace(receipt, refresh_generation=3), **evidence)
    builder.get_remote_source_root.return_value = SystemFile("folder", 4, True)
    assert not store.proves_final_queue(root.file_id, dispatch, receipt, **evidence)


@pytest.mark.parametrize("change", ["verified", "short", "stale", "stopped"])
def test_pending_parent_can_settle_after_last_child_was_placed(tmp_path, change):
    with _downloads(tmp_path) as controller:
        key = ModelFile.build_file_id("peer", "one")
        other = ModelFile.build_file_id("peer", "two")
        history = controller._Controller__persist
        pending = controller._pending_completions
        pending.add(("peer", "one", "one"))
        pending.add(("peer", "two", "two"))
        if change == "stopped":
            history.stopped_file_names.add(key)
            controller._Controller__updater.sync_persist_to_all_builders()

        source = tmp_path / "one" / "remote" / "peer" / "payload.bin"
        target = tmp_path / "one" / "final" / "peer" / "payload.bin"
        target.parent.mkdir()
        target.write_bytes(b"x" * (98 if change == "short" else 100))
        stamp = source.stat().st_mtime_ns - (30_000_000_000 if change == "stale" else 0)
        os.utime(target, ns=(stamp,) * 2)
        controller._Controller__local_scan_process.run_loop()
        with patch.object(type(controller.stage_execution), "move_automatic", side_effect=AssertionError("unexpected move")):
            controller.runtime_turn.run()
            controller.runtime_turn.run()
        assert (key in history.downloaded_file_names) is (change == "verified")
        assert key not in history.final_move_succeeded_file_names
        assert other not in history.downloaded_file_names
        assert (key in pending) is (change in ("short", "stale"))
        if change == "verified":
            assert controller._Controller__model.get_file(key).state == ModelFile.State.DOWNLOADED
        assert target.exists() and not (tmp_path / "one" / "stage" / "peer").exists()


@pytest.mark.parametrize("case", ["empty", "child", "first", "unknown", "stopped", "active", "collision"])
def test_only_idle_empty_stage_is_ignored_when_a_previous_download_disappears(case):
    builder = ModelBuilder()
    remote = SystemFile("folder", 5, True)
    remote.add_child(SystemFile("payload", 5))
    stage = SystemFile("folder", 0, True, is_staging=True)
    stage.add_child(SystemFile("nested", 0, True, is_staging=True))
    if case == "child":
        stage.add_child(SystemFile("empty", 0, is_staging=True))
    if case == "collision":
        stage.has_staging_collision = True
    builder.set_remote_files([remote])
    builder.set_local_files([stage])
    if case != "first":
        builder.set_downloaded_files({remote.name})
    if case == "unknown":
        builder.set_unknown_local_path_pair_ids({None})
    if case == "stopped":
        builder.set_stopped_files({remote.name})
    if case == "active":
        builder.set_active_files([stage])
    row = builder.build_model().get_file(remote.name)
    assert (row.state == ModelFile.State.DELETED) is (case == "empty")
    assert row.local_present is (case != "empty")


@pytest.mark.parametrize("progressive", [True, False])
@pytest.mark.parametrize("layout", ["only-final", "split", "unknown"])
def test_scanner_records_final_provenance_only_after_checking_stage(tmp_path, progressive, layout):
    from controller.scan.local_scanner import LocalScanner

    final, stage = tmp_path / "final", tmp_path / "stage"
    (final / "folder").mkdir(parents=True)
    (final / "folder" / "leaf").write_bytes(b"file")
    stage.mkdir()
    if layout == "split":
        (stage / "folder").mkdir()
        (stage / "folder" / "part").write_bytes(b"piece")
    scanner = LocalScanner(str(final), False, staging_path=str(stage) if layout != "unknown" else None)
    published = []
    if progressive:
        scanner.set_progress_callback(lambda files, *args: published.extend(files))
    roots = scanner.scan()
    assert len(roots) == 1
    if progressive:
        assert published == roots
    assert roots[0].has_staging_origin is {"only-final": False, "split": True, "unknown": None}[layout]


@pytest.mark.parametrize("unsafe", ["incomplete", "ambiguous", "collision"])
def test_manifest_does_not_certify_an_uncertain_final_root(unsafe):
    from controller.scan.local_manifest import LocalRootManifest

    row = SystemFile("folder", 3, True)
    row.has_staging_collision = unsafe == "collision"
    names = {row.name}
    if unsafe == "ambiguous":
        row.name_lossy = True
    manifest = LocalRootManifest(names, set(), None, None)
    manifest.remember(row.name, row, paired=unsafe != "incomplete")
    assert manifest.complete() == [row]
    assert row.has_staging_origin is None


def test_whole_folder_owner_reserves_only_its_verified_children():
    from controller.child_reconciliation import ChildCandidates
    from model.transfer import TransferKind, TransferStatus

    active, retiring, partial, unrelated, queued = (
        ModelFile.build_file_id("folder", pair) for pair in ("one", "two", "three", "four", "five")
    )
    candidates = ChildCandidates.read(lambda: (
        (active, "a"), (active, "b"), (retiring, "a"), (partial, "a"), (unrelated, "a"), (queued, "a"),
    ), [])
    running = TransferStatus(2, TransferKind.FOLDER_WORK, TransferStatus.State.RUNNING, "folder")
    running.path_pair_id = "one"
    waiting = TransferStatus(3, TransferKind.FOLDER_WORK, TransferStatus.State.QUEUED, "folder")
    waiting.path_pair_id = "five"
    verified = Mock(side_effect=lambda key: key in {active, retiring, unrelated, queued})

    candidates.reserve_complete_folders([running, waiting], {retiring, partial}, verified)
    assert candidates.active == {ModelFile.build_file_id("folder/" + leaf, pair)
                                 for pair, leaf in (("one", "a"), ("one", "b"), ("two", "a"))}
    assert sorted(call.args[0] for call in verified.call_args_list) == sorted((active, retiring, partial))
    assert len(candidates.file_ids) == 6


def test_retiring_folder_keeps_only_the_submitted_copy_eligible():
    from controller.child_reconciliation import ChildCandidates
    from model.transfer import TransferKind, TransferStatus

    running, pending, transferring = (ModelFile.build_file_id("folder", pair) for pair in ("one", "two", "three"))
    reserved = ModelFile.build_file_id("folder/ready", "three")
    candidates = ChildCandidates.read(lambda: tuple(
        (key, name) for key in (running, pending, transferring) for name in ("ready", "fresh")
    ), [])
    candidates.active.add(reserved)
    mirror = TransferStatus(1, TransferKind.FOLDER_WORK, TransferStatus.State.RUNNING, "folder")
    mirror.path_pair_id = "one"
    child = Mock(return_value="folder/ready")

    candidates.reserve_complete_folders([mirror], {running, pending, transferring}, lambda _: True, child)

    assert candidates.file_ids - candidates.active == {ModelFile.build_file_id("folder/ready", "two")}
    assert [call.args for call in child.call_args_list] == [("two", "folder"), ("three", "folder")]


def test_complete_scanned_folder_keeps_last_leaf_despite_an_older_active_sample():
    from controller.child_reconciliation import ChildCandidates
    from controller.staging_leaf_proof import verified_complete_transfer_tree

    stamp = 1_700_000_000_000_000_000
    remote = SystemFile("folder", 8, True)
    remote.add_child(SystemFile("a", 3, mtime_ns=stamp + 1))
    remote.add_child(SystemFile("b", 5, mtime_ns=stamp + 2))
    local = SystemFile("folder", 8, True, has_staging_origin=True)
    local.add_child(SystemFile("a", 3, mtime_ns=stamp, has_staging_origin=False))
    local.add_child(SystemFile("b", 5, mtime_ns=stamp, is_staging=True))
    active = SystemFile("folder", 0, True, is_staging=True)
    builder = ModelBuilder()
    builder.set_remote_files([remote])
    builder.set_local_files([local])
    builder.set_active_files([active])
    assert verified_complete_transfer_tree(remote, local) == ()
    assert not builder.has_verified_complete_staging_remote_identity("folder")
    candidates = ChildCandidates.read(builder.get_finalizable_staging_leaf_candidates, [])
    assert candidates.file_ids == {"folder/b"}
    candidates.reserve_complete_folders([], {"folder"}, builder.has_complete_staging_folder_scan)
    assert candidates.active == {"folder/b"}
