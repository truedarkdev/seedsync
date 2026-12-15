import errno
from hashlib import sha256
from logging import getLogger
from pathlib import Path
import os
import sys
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest
from controller import Controller, directory_merge, placement_publication, retirement_journal, stage_publication
from controller.archive_trace import MoveReport
from controller.child_placement import ChildPlacementOffer, ChildPlacementSource
from controller.child_placement_retries import ChildPlacementRetries
from controller.collision_work import CollisionWork
from controller.native_child_placement import NativeChildRecovery
from controller.placement_boundary import ChildPublicationBoundary
from controller.model_updater import _AutomaticMoveBoundary, _ModelUpdateTimedModelLock
from controller.placement_artifacts import StagingArtifactScope
from controller.placement_observation import LocalMovePublication, _MoveMutationOutcome, _MoveMutationTracker
from controller.scan.progressive import _ProgressiveScanAccumulator
from controller.storage_geometry import ensure_placement_parent
from model import ModelFile
from system import SystemFile
from tests.unittests.test_controller.test_private_copy_controller_isolation import _fixture_controller


requires_native_retirement = pytest.mark.skipif(sys.platform != "linux", reason="requires native hard-link recovery")


def test_cleanup_trace_rejects_unknown_labels_and_bounds_counts(monkeypatch):
    trace = Mock(spec=["record"])
    rows = [
        retirement_journal.LegacyCleanupResult("private-source", "skipped", "private-reason"),
        retirement_journal.LegacyCleanupResult("private-source", "private-outcome", "sidecar"),
        retirement_journal.LegacyCleanupResult("private-source", "skipped", "sidecar",
                                                directory_count=-1, candidate_count=10000, sidecar_present=True),
    ]
    monkeypatch.setattr(retirement_journal, "cleanup_empty_legacy_claims", lambda *args, **kwargs: iter(rows))
    stage_publication.cleanup_empty_retired_claims(None, "example", getLogger(__name__), trace)
    assert trace.record.call_count == 1
    assert "private" not in repr(trace.record.call_args)
    assert trace.record.call_args.args[2] == {
        "schema": "retirement_cleanup.v1", "outcome": "skipped", "reason": "sidecar",
        "directory_count": 0, "candidate_count": 128, "sidecar_present": True,
    }


def test_stage_reuses_entry_journal_and_keeps_custody_when_cleanup_diagnostics_fail(tmp_path, monkeypatch):
    stage, final = tmp_path / "stage", tmp_path / "final"
    stage.mkdir()
    final.mkdir()
    source, destination = stage / "item", final / "item"
    source.write_bytes(b"complete contents")
    claim = stage / (".seedsync-retire-" + "f" * 48)
    claim.mkdir()
    logger = getLogger(__name__)
    registry = CollisionWork(lambda: None, logger)
    scanner = SimpleNamespace(generation=3, force_scan=Mock())
    trace = Mock(spec=["record"], record=Mock(side_effect=RuntimeError("fixture trace failure")))
    report = MoveReport(logger, None, "item", None, str(stage), str(final), ModelFile.build_file_id("item", None))
    move = stage_publication.StagePublication(
        "item", None, tuple(map(str, (stage, final, source, destination))), None,
        LocalMovePublication("item", None, begin=None, finish=None, pending=None, bind=None, record=None),
        report, breadcrumb_trace=trace,
    )
    bindings = []
    replay = placement_publication.replay_stage_retirement

    def observe(src, dst, retirement, *args, **kwargs):
        bindings.append(retirement)
        return replay(src, dst, retirement, *args, **kwargs)

    monkeypatch.setattr(placement_publication, "replay_stage_retirement", observe)
    assert move.prepare_retirement(str(tmp_path / "settings.cfg"), "/remote", scanner) is None
    assert not claim.exists()
    assert move.source_outcome(registry) is None
    assert move.publish(
        scanner, registry, NativeChildRecovery(), Mock(),
        held_claim=lambda: pytest.fail("unexpected collision"), claim_leaf=None, planned=None, claim_limit=128,
        create_parent=True, record=lambda **event: trace.record("controller", event["message"], event["details"]()),
    ) is Controller.MoveFromStagingResult.COMPLETED
    scanner.force_scan.assert_called_once()
    assert len(bindings) == 2 and bindings[0] is bindings[1] and bindings[0].replay_at_entry
    assert not source.exists() and destination.read_bytes() == b"complete contents"
    assert {call.args[1] for call in trace.record.call_args_list} >= {"retirement_cleanup", "final_move_before_local_scan"}


@requires_native_retirement
@pytest.mark.parametrize("arrival", ["directory", "symlink", "ambiguous"])
def test_direct_placement_checks_the_exact_parent_even_when_a_sibling_creates_it(tmp_path, monkeypatch, arrival):
    controller = _fixture_controller(tmp_path)
    stage, final, outside = tmp_path / "stage", tmp_path / "final", tmp_path / "outside"
    (stage / "folder").mkdir(parents=True)
    final.mkdir()
    outside.mkdir()
    path = final / "folder"
    source = stage / "folder/leaf"
    source.write_bytes(b"physical staged bytes")
    controller._Controller__staging_path = str(stage)
    controller._Controller__legacy_local_path = str(final)
    controller._Controller__legacy_remote_path = '/synthetic-remote'
    mkdir = os.mkdir
    arrivals = []

    def competing_mkdir(candidate, *args, **kwargs):
        if Path(candidate) == path and not arrivals:
            if arrival == "symlink":
                path.symlink_to(outside, target_is_directory=True)
            else:
                mkdir(path)
            arrivals.append(candidate)
        return mkdir(candidate, *args, **kwargs)

    monkeypatch.setattr(os, "mkdir", competing_mkdir)
    name = "folder\\leaf" if arrival == "ambiguous" else "folder/leaf"
    if arrival == "ambiguous":
        assert controller._Controller__resolve_safe_final_move_paths(name)[2] == str(source)
    result = controller._Controller__move_from_staging(name)
    if arrival == "directory":
        assert result is Controller.MoveFromStagingResult.COMPLETED
        assert not source.exists()
        assert (path / "leaf").read_bytes() == b"physical staged bytes"
    else:
        assert result is Controller.MoveFromStagingResult.FAILED
        assert source.read_bytes() == b"physical staged bytes"
        assert not (path / "leaf").exists()
    assert bool(arrivals) == (arrival != "ambiguous")
    assert not list(outside.iterdir())


@requires_native_retirement
@pytest.mark.parametrize("error", [OSError(errno.EIO, "scanner unavailable"), RuntimeError("scanner unavailable")])
def test_committed_placement_stays_completed_if_local_scan_request_fails(tmp_path, monkeypatch, error):
    controller = _fixture_controller(tmp_path)
    stage, final = tmp_path / "stage", tmp_path / "final"
    stage.mkdir()
    final.mkdir()
    source, destination = stage / "item", final / "item"
    source.write_bytes(b"final payload")
    before = source.stat()
    controller._Controller__staging_path = str(stage)
    controller._Controller__legacy_local_path = str(final)
    requested = []

    def request_scan(_scanner, *args, caller):
        assert caller == "final_move"
        assert not source.exists() and destination.stat().st_ino == before.st_ino
        requested.append(args)
        raise error

    monkeypatch.setattr(stage_publication, "force_scan_with_caller", request_scan)
    try:
        result = controller._Controller__move_from_staging("item")
        assert requested == [()]
        assert result is Controller.MoveFromStagingResult.COMPLETED
        assert not source.exists() and destination.read_bytes() == b"final payload"
    finally:
        controller.exit()


def test_final_move_scan_keeps_the_retry_caller_when_warning_output_fails(monkeypatch):
    scanner, logger = Mock(), Mock()
    request = Mock(side_effect=OSError(errno.EIO, "scanner unavailable"))
    logger.warning.side_effect = RuntimeError("logger unavailable")
    monkeypatch.setattr(stage_publication, "force_scan_with_caller", request)

    stage_publication.request_final_move_scan(scanner, "pair", logger, caller="manual_move_retry")

    request.assert_called_once_with(scanner, "pair", caller="manual_move_retry")
    logger.warning.assert_called_once()


@requires_native_retirement
@pytest.mark.parametrize("exact_source", [False, True])
def test_staging_owner_offers_native_merge_only_with_exact_first_leaf_source(tmp_path, monkeypatch, exact_source):
    staging, final_root = tmp_path / "stage", tmp_path / "final"
    source, destination = staging / "item", final_root / "item"
    source.mkdir(parents=True)
    destination.mkdir(parents=True)
    stage_leaf = source / "leaf"
    stage_leaf.write_bytes(b"stage bytes")
    name, pair = "item", "pair"
    remote = SystemFile(name, stage_leaf.stat().st_size, True)
    remote.add_child(SystemFile(stage_leaf.name, stage_leaf.stat().st_size))
    scope = directory_merge.MergeScope(*map(str, (source, destination, staging, final_root)), ())
    proof = directory_merge.read_merge_preflight(scope, StagingArtifactScope(str(staging), str(source), remote), lambda: False)
    assert proof is not None
    prepared = Mock(return_value=proof)
    monkeypatch.setattr(directory_merge, "prepare_merge", prepared)
    boundary, builder = Mock(), Mock()
    owners = NativeChildRecovery()
    report = MoveReport(getLogger(__name__), None, name, pair, str(staging), str(final_root), ModelFile.build_file_id(name, pair))
    move = stage_publication.StagePublication(
        name, pair, tuple(map(str, (staging, final_root, source, destination))), boundary,
        LocalMovePublication(name, pair, begin=None, finish=None, pending=None, bind=None, record=None),
        report, copy_placement=Mock(),
    )
    info = stage_leaf.stat()
    source_proof = ChildPlacementSource((info.st_size if exact_source else 0, info.st_mtime_ns // 1_000_000_000), (0, 0), 0)
    read_source = Mock(return_value=source_proof)
    native = stage_publication.NativeMergeAdmission(Mock(return_value=SimpleNamespace(is_current=lambda: True)), read_source)
    selected = move.plan_merge(owners, None, tuple, builder, boundary, lambda _: False, native)

    if exact_source:
        assert isinstance(selected, ChildPlacementOffer)
        assert selected.merge is not None
        assert selected.source is not None and selected.source.filesystem_identity == selected.merge.leaf.leaf.stage_stamp
        repeated = move.plan_merge(owners, None, tuple, builder, boundary, lambda _: False, native)
        assert isinstance(repeated, ChildPlacementOffer)
        assert repeated.merge is not None and repeated.merge.plan is selected.merge.plan
        finalize = Mock()
        retries = ChildPlacementRetries((1,))
        assert selected.submit_merge(owners, retries, lambda path: path == name,
                                     finalize) is Controller.MoveFromStagingResult.DEFERRED
        assert owners.merge_plan(pair, name) is None
        assert repeated.submit_merge(owners, retries, lambda _: False,
                                     finalize) is Controller.MoveFromStagingResult.DEFERRED
        finalize.assert_not_called()
    else:
        assert isinstance(selected, directory_merge.MergeCommit)
        assert owners.merge_plan(pair, name) is None
    prepared.assert_called_once()
    read_source.assert_called_once_with(name, stage_leaf.name, pair)
    assert stage_leaf.read_bytes() == b"stage bytes" and not list(destination.iterdir())


def _leave_linked_retirement(source, destination, journal, context, roots, *, claimed=False):
    operation = "unlink" if claimed else "rename"
    original = getattr(os, operation)

    def interrupt_claim(path, *args, **kwargs):
        candidate = Path(path)
        if (claimed and candidate.parent == source.parent and candidate.name.startswith(".seedsync-retire-")) or (
                not claimed and candidate == source):
            raise OSError(errno.EIO, "test stops after making the exact native link")
        return original(path, *args, **kwargs)

    with patch.object(os, operation, side_effect=interrupt_claim):
        with pytest.raises(OSError, match="test stops after making the exact native link"):
            retirement_journal.publish_regular_link(str(source), str(destination), journal, context, roots, None)


@requires_native_retirement
@pytest.mark.parametrize('arrival', ['entry_probe', 'lower_publisher', 'entry_claim'])
def test_late_link_retirement_does_not_bypass_the_ordinary_stop_gate(tmp_path, monkeypatch, arrival):
    controller = _fixture_controller(tmp_path)
    updater = controller._Controller__updater
    stage, final = tmp_path / 'stage', tmp_path / 'final'
    stage.mkdir()
    final.mkdir()
    controller._Controller__staging_path = str(stage)
    controller._Controller__legacy_local_path = str(final)
    controller._Controller__legacy_remote_path = '/synthetic-remote'
    name = 'late-journal.bin'
    src, dst = stage / name, final / name
    src.write_bytes(b'late linked transfer')
    expected = sha256(src.read_bytes()).hexdigest()
    inode = src.stat().st_ino
    candidate = ModelFile(name, False)
    roots = (str(stage), str(final))
    journal, context = controller._Controller__retirement_binding(name, None, str(src), str(dst), roots)
    original_path_exists = retirement_journal.path_exists
    injecting = False
    before = []
    stage_owner = src

    def install_late_journal():
        nonlocal injecting, stage_owner
        injecting = True
        assert not Path(journal).exists()
        assert src.stat().st_ino == inode and not dst.exists()
        claimed = arrival == "entry_claim"
        _leave_linked_retirement(src, dst, journal, context, roots, claimed=claimed)
        saved = retirement_journal.read(journal)
        if claimed:
            assert not src.exists()
            stage_owner = Path(saved["claim"])
        assert stage_owner.stat().st_ino == dst.stat().st_ino == inode
        assert saved["phase"] == ("deleting" if claimed else "linked")
        before.append(Path(journal).read_bytes())
        controller.queue_command(Controller.Command(Controller.Command.Action.STOP, candidate.file_id))

    def enter_publisher(final_root, filename):
        install_late_journal()
        return ensure_placement_parent(final_root, filename)

    def entry_probe(path):
        present = original_path_exists(path)
        if path == journal and not present and not injecting:
            install_late_journal()
        return present

    if arrival != 'lower_publisher':
        monkeypatch.setattr(retirement_journal, 'path_exists', entry_probe)
    else:
        monkeypatch.setattr(stage_publication, 'ensure_placement_parent', enter_publisher)
    lock = _ModelUpdateTimedModelLock(controller._Controller__model_lock, None)
    try:
        with lock:
            boundary = _AutomaticMoveBoundary(updater, controller, lock, candidate, None)
            result = controller._Controller__move_from_staging(name, automatic_move_boundary=boundary)
        assert before and not controller._Controller__command_queue.empty()
        assert result is Controller.MoveFromStagingResult.DEFERRED
        assert stage_owner.stat().st_ino == dst.stat().st_ino == inode
        assert sha256(dst.read_bytes()).hexdigest() == expected
        assert Path(journal).read_bytes() == before[0]
    finally:
        controller.exit()


@requires_native_retirement
@pytest.mark.parametrize("existing_journal", [False, True])
def test_standalone_publisher_guards_owned_stage_with_or_without_a_journal(tmp_path, monkeypatch, existing_journal):
    stage, final = tmp_path / "stage", tmp_path / "final"
    stage.mkdir()
    final.mkdir()
    source, destination = stage / "item", final / "item"
    source.write_bytes(b"complete contents")
    original = source.stat()
    journal = str(tmp_path / "journal.json")
    roots = str(stage), str(final)
    retirement = placement_publication.RetirementBinding(journal, None, roots)
    if existing_journal:
        _leave_linked_retirement(source, destination, journal, None, roots)
    else:
        monkeypatch.setattr(retirement_journal, "read", lambda *_: pytest.fail("marker-free move opened a journal"))

    boundary = SimpleNamespace(publish_no_replace=lambda operation: False)
    with pytest.raises(placement_publication.MovePublicationDeferred):
        placement_publication.publish_staging_no_replace(
            str(source), str(destination), automatic_move_boundary=boundary, retirement=retirement,
        )
    assert os.path.samestat(original, source.stat())
    assert destination.exists() is existing_journal

    def permit(operation):
        operation()
        return True

    boundary.publish_no_replace = permit
    placement_publication.publish_staging_no_replace(
        str(source), str(destination), automatic_move_boundary=boundary, retirement=retirement,
    )
    assert not source.exists() and os.path.samestat(original, destination.stat())
    assert destination.read_bytes() == b"complete contents"


def _publication(accumulator, *, bind=None, finish=None, record=None):
    return LocalMovePublication(
        "root/leaf", "pair", begin=lambda root, pair, generation: accumulator.begin_root_invalidation(pair, root, generation),
        finish=finish or (lambda root, pair, token, changed, at=None:
                          accumulator.finish_root_invalidation(pair, root, token, changed, at)),
        pending=accumulator.has_pending_root_move, bind=bind, record=record,
    )


def test_local_completion_commits_the_exact_token_before_optional_projection(tmp_path):
    destination = tmp_path / "final"
    destination.write_bytes(b"verified")
    saved = destination.stat()
    tracker = _MoveMutationTracker()
    tracker.capture_regular_destination(str(destination), saved)
    accumulator = _ProgressiveScanAccumulator()
    published = []

    def record(info, at):
        assert accumulator.awaits_post_move_scan("pair", "root", 5, token)
        assert os.path.samestat(info, saved)
        published.append(at)

    publication = _publication(accumulator, record=record)
    publication.begin(5)
    root, token = publication.invalidation
    assert root == "root" and accumulator.has_pending_root_move("pair", root, token)
    publication.completed(tracker, str(destination))
    assert len(published) == 1 and publication.take_invalidation() is None
    assert accumulator.awaits_post_move_scan("pair", "root", 5, token)


@pytest.mark.parametrize("outcome", [_MoveMutationOutcome.NO_MUTATION, _MoveMutationOutcome.UNCERTAIN])
def test_unsettled_or_transferred_scan_token_keeps_its_physical_outcome(outcome):
    accumulator = _ProgressiveScanAccumulator()
    publication = _publication(accumulator)
    publication.begin(5)
    root, token = publication.invalidation
    publication.finish_unsettled(outcome)
    assert accumulator.has_root_move_invalidation("pair", root) is (outcome is _MoveMutationOutcome.UNCERTAIN)
    assert publication.invalidation is None

    publication.begin(6)
    root, token = publication.take_invalidation()
    publication.finish_unsettled(_MoveMutationOutcome.NO_MUTATION)
    assert accumulator.has_pending_root_move("pair", root, token)


@pytest.mark.parametrize("failure", ["bind", "after_commit"])
def test_optional_recovery_failure_cancels_only_its_pending_scan_token(tmp_path, failure):
    destination = tmp_path / "final"
    destination.write_bytes(b"verified")
    tracker = _MoveMutationTracker()
    tracker.capture_regular_destination(str(destination), destination.stat())
    accumulator = _ProgressiveScanAccumulator()

    def bind(*_):
        if failure == "bind":
            raise RuntimeError("tool could not bind optional recovery metadata")

    def finish(root, pair, token, changed, at=None):
        accumulator.finish_root_invalidation(pair, root, token, changed, at)
        if changed and failure == "after_commit":
            raise RuntimeError("tool failed after committing the token")

    def record(*_, **__):
        pytest.fail("failed recovery projected a Final result")

    publication = _publication(accumulator, bind=bind, finish=finish, record=record)
    publication.recovered(tracker, str(destination), 5)
    assert tracker.published_regular_stat is not None and publication.invalidation is None
    assert accumulator.has_root_move_invalidation("pair", "root") is (failure == "after_commit")


@pytest.mark.parametrize("step,transfers", [(placement_publication.NativeChildPublishStep.PREPARE, False),
                                           (placement_publication.NativeChildPublishStep.RENAME, True),
                                           (placement_publication.NativeChildPublishStep.SETTLE, True)])
def test_stage_publication_transfers_only_the_admitted_native_child_fence(step, transfers):
    accumulator = _ProgressiveScanAccumulator()
    scan = _publication(accumulator)
    child = Mock(spec=ChildPublicationBoundary)
    child.native_placement = None
    move = stage_publication.StagePublication(
        "root/leaf", "pair", ("/stage", "/final", "/stage/root/leaf", "/final/root/leaf"),
        child, scan, Mock(spec=MoveReport),
    )
    scan.begin(5)
    root, token = scan.invalidation
    error = placement_publication.NativeChildMoveDeferred(step)

    assert move.defer(error) is Controller.MoveFromStagingResult.DEFERRED
    move.finish(NativeChildRecovery(), Mock())
    assert child.native_continuation is error
    assert accumulator.has_pending_root_move("pair", root, token) is transfers
    if transfers:
        assert child.native_sync_invalidation == token
    assert scan.invalidation is None


@requires_native_retirement
@pytest.mark.parametrize("change", ["other_pair", "replaced_final", "unchanged"])
def test_missing_stage_settles_only_its_exact_completed_comparison(tmp_path, change):
    source, final = tmp_path / "stage" / "leaf", tmp_path / "final" / "leaf"
    for path in (source, final):
        path.parent.mkdir()
        path.write_bytes(b"identical")
        os.utime(path, (1000, 1000))
    file_id = ModelFile.build_file_id("leaf", "pair")
    collisions = CollisionWork(lambda: None, getLogger(__name__))
    try:
        collisions.compare_leaf(str(source), str(final), "pair", _MoveMutationTracker(file_id))
        collisions.comparison.result(timeout=3)
        claim = collisions.claim
        assert claim is not None and not source.exists()
        pair = "other" if change == "other_pair" else "pair"
        move = stage_publication.StagePublication(
            "leaf", pair, (str(source.parent), str(final.parent), str(source), str(final)),
            None, _publication(_ProgressiveScanAccumulator()), Mock(spec=MoveReport),
        )
        admitted = move.admit_collision(collisions, ("",), claim)
        assert admitted == (change != "other_pair")
        if change == "replaced_final":
            replacement = tmp_path / "replacement"
            replacement.write_bytes(b"identical")
            os.utime(replacement, (1000, 1000))
            replacement.replace(final)
        if change == "unchanged":
            assert move.source_outcome(collisions) is Controller.MoveFromStagingResult.ALREADY_COMPLETED
            assert collisions.claim is None
        else:
            if admitted:
                assert move.source_outcome(collisions) is Controller.MoveFromStagingResult.DEFERRED
            assert collisions.claim is claim
            assert Path(claim.private).read_bytes() == b"identical"
        assert final.read_bytes() == b"identical"
    finally:
        collisions.shutdown()
