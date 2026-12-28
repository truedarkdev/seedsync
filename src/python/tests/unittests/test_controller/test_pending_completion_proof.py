from copy import deepcopy
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from controller.model_builder import ModelBuilder
from controller.pending_completion import PendingCompletions
from controller.pending_completion_proof import (
    ActiveCheckpoints, CompletionAuthority, CompletionBlocker, CompletionCandidateSources, CompletionDiff,
    CompletionRoute, CompletionScope, LocalScanCohort, RegularSourceProof,
    describe_local_completion_proof, has_mirror_checkpoint, pending_completion_subject,
)
from controller.scan import ScannerResult
from controller.scan.progressive import _ProgressiveScanAccumulator
from model import Model, ModelFile
from system import SystemFile


@pytest.mark.parametrize("overrides,journal,blocker,reads", (
    ({"local_reconciled": False, "remote_reconciled": False}, False, CompletionBlocker.LOCAL, []),
    ({"remote_reconciled": False}, False, CompletionBlocker.REMOTE, []),
    ({"local_reconciled": False, "poll_healthy": False}, False, CompletionBlocker.POLL, ["local"]),
    ({"local_reconciled": False, "globally_idle": False}, True, CompletionBlocker.IDLE, ["local"]),
    ({"globally_idle": False, "exact_active_owner": True}, False, CompletionBlocker.EXACT_OWNER, ["peer"]),
    ({"globally_idle": False, "unscoped_active_owner": True}, False, CompletionBlocker.UNSCOPED_OWNER, ["peer"]),
    ({"local_reconciled": False, "globally_idle": False}, False, None, ["local", "peer"]),
    ({}, False, None, []),
))
def test_context_gates_before_physical_completion(overrides, journal, blocker, reads):
    scope = CompletionScope(True, True, True, True, False, False)._replace(**overrides)
    calls = []
    receipt = {"kind": "verified regular root"}

    def read_local():
        calls.append("local")
        return True

    def read_peer():
        calls.append("peer")
        return receipt

    actual = scope.authorize(read_local, read_peer, journal_recovery=journal)
    assert actual.blocker is blocker
    assert calls == reads
    assert actual.peer_proof is (receipt if blocker is None and "peer" in reads else None)


def test_subject_requires_exact_pair_and_accepts_equivalent_label_aliases():
    file = ModelFile("same-name", False)
    file.path_pair_id, file.path_pair_name = "pair", "new label"
    model = Model()
    model.add_file(file)
    pending = PendingCompletions((
        (file.name, None, None), (file.name, "pair", "old label"),
    ))
    assert model.get_file(file.name) is file
    assert pending_completion_subject(pending, model, file.name) is None
    assert pending_completion_subject(pending, model, file.file_id) is file
    pending.discard(file.file_id)
    pending.add((file.file_id, None, None))
    assert file.file_id in pending
    assert pending_completion_subject(pending, model, file.file_id) is None


def test_completion_route_is_derived_from_current_proof_and_scope_only():
    pending = PendingCompletions((("item", None, None),))
    builder = Mock(spec=ModelBuilder)
    sources = CompletionCandidateSources(builder, None, {})
    receipt = {"root": SystemFile("item", 10)}
    idle = CompletionAuthority(None)
    allowed = sources.placement(pending, "item", idle, RegularSourceProof(receipt, True), receipt, recovering=False)
    assert allowed.route is CompletionRoute.REGULAR
    builder.has_verified_complete_staging_remote_identity.assert_not_called()

    builder.has_verified_complete_staging_remote_identity.return_value = True
    builder.has_complete_local_coverage.return_value = True
    assert sources.placement(pending, "item", idle, RegularSourceProof(None, False), None,
                             recovering=False).route is CompletionRoute.ORDINARY
    assert sources.placement(pending, "item", CompletionAuthority(None, receipt), None, receipt,
                             recovering=False).route is CompletionRoute.PEER
    assert pending.authority_rebuilt("item")
    refusal = sources.placement(pending, "item", CompletionAuthority(CompletionBlocker.EXACT_OWNER),
                                RegularSourceProof(receipt, True), receipt, recovering=True)
    assert refusal.route is None and refusal.reason == "active_exact_owner"
    assert not pending.authority_rebuilt("item")
    assert sources.placement(pending, "item", idle, None, None, recovering=True).route is CompletionRoute.JOURNAL
    builder.has_verified_complete_staging_remote_identity.assert_called_once_with("item")


@pytest.mark.parametrize("blocker", list(CompletionBlocker))
@pytest.mark.parametrize("mode", ["waiting", "acknowledged", "recovery", "changed"])
def test_only_a_pending_negative_check_survives_a_blocked_placement_turn(blocker, mode):
    pending = PendingCompletions((("root", "one", None),))
    key = ModelFile.build_file_id("root", "one")
    pending.acknowledge_authority(key)
    if mode != "acknowledged":
        pending.await_source(key)
    builder = Mock(spec=ModelBuilder)
    sources = CompletionCandidateSources(builder, None, {})
    refused = sources.placement(
        pending, key, CompletionAuthority(blocker), None, None,
        recovering=mode == "recovery", unchanged_wait=mode != "changed",
    )
    assert refused.route is None
    expected = mode == "waiting" and blocker is CompletionBlocker.POLL
    assert pending.authority_rebuilt(key) is expected
    assert pending.awaiting_source(key) is expected
    builder.has_verified_complete_staging_remote_identity.assert_not_called()
    builder.has_complete_local_coverage.assert_not_called()


def test_pending_diff_distinguishes_unseen_folder_discard_stop_and_reservation():
    folder = ModelFile("root", True)
    prior = ModelFile("root", True)
    prior.remote_size = 100

    def decide(**overrides):
        scope = dict(reserved=False, stopped=False, folder_waiting=False, recovering=False)
        scope.update(overrides)
        return CompletionDiff.classify(folder, prior, **scope)

    assert decide() is CompletionDiff.LOCAL_MISSING
    assert decide(folder_waiting=True) is CompletionDiff.FOLDER_WAITING
    assert decide(recovering=True) is CompletionDiff.EVIDENCE_MISSING
    assert decide(reserved=True) is CompletionDiff.LOCAL_BYTES
    assert decide(reserved=True, stopped=True) is CompletionDiff.STOPPED
    folder.local_size = 100
    assert decide() is CompletionDiff.LOCAL_BYTES
    folder.state = ModelFile.State.DOWNLOADED
    assert decide() is CompletionDiff.TERMINAL


def test_active_checkpoint_receipt_is_exact_pair_and_fresh():
    scanned_at = datetime(2026, 1, 1)
    selected = SystemFile("part.bin", 100)
    selected.path_pair_id = "pair-a"
    selected.status_sidecar_ready = True
    peer = SystemFile("part.bin", 100)
    peer.path_pair_id = "pair-b"
    selected_id = ModelFile.build_file_id(selected.name, selected.path_pair_id)
    peer_id = ModelFile.build_file_id(peer.name, peer.path_pair_id)
    scan = ScannerResult(scanned_at, [selected, peer])
    accepted = ActiveCheckpoints.from_scan(scan)
    earlier = scanned_at - timedelta(seconds=1)

    assert accepted.covers(selected_id, earlier)
    assert accepted.covers(selected_id, None)
    assert not accepted.covers(selected_id, scanned_at)
    assert not accepted.covers(peer_id, earlier)
    scan.failed = True
    assert not ActiveCheckpoints.from_scan(scan).covers(selected_id, earlier)
    assert accepted.covers(selected_id, earlier)


@pytest.mark.parametrize("full", [False, True])
@pytest.mark.parametrize("committed", [False, True])
def test_protected_mirror_never_borrows_a_new_scan_time(full, committed):
    pair, name, session = "one", "folder", "scan"
    key = ModelFile.build_file_id(name, pair)
    accumulator = _ProgressiveScanAccumulator(retain_remote_fingerprints=False)
    builder = ModelBuilder()
    retired = datetime(2026, 1, 1)

    def root(size, sidecar=False):
        folder = SystemFile(name, size, True, is_staging=sidecar)
        folder.path_pair_id = pair
        leaf = SystemFile("part", size, is_staging=sidecar)
        leaf.status_sidecar_ready = sidecar
        folder.add_child(leaf)
        return folder

    def observe(file, generation, started, *, complete=True):
        accumulator.apply([ScannerResult(
            started, [file], scanned_path_pair_ids={pair}, generation=generation,
            session_token=session, is_progress=True, is_scan_final=complete, is_full_snapshot=complete,
            completed_path_pair_ids={pair} if complete else set(),
            full_snapshot_path_pair_ids={pair} if complete else set(),
            root_scan_outcomes_by_pair={pair: {name: (True, True)}}, scan_started_at=started,
        )], {pair})
        admitted = accumulator.current_root_scan_sources()
        builder.adopt_local_root_scan_sources(admitted)
        return admitted[key][0]

    builder.set_remote_files([root(100)])
    partial = root(97, sidecar=True)
    assert observe(partial, 1, retired - timedelta(seconds=1)) is partial
    token = accumulator.begin_root_invalidation(pair, name, 1)
    assert token is not None
    newer = retired + timedelta(seconds=1)
    assert observe(root(100), 2, newer, complete=full) is partial
    row = builder.build_model().get_file(key)
    cohort = LocalScanCohort(session, 2)
    assert builder.has_current_local_root_scan_proof(key, *cohort, expected_source=partial)
    assert not has_mirror_checkpoint(row, key, retired, cohort, builder, accumulator)
    accumulator.finish_root_invalidation(pair, name, token, committed, completed_at=newer)
    assert accumulator.current_root_scan_source_with_started_at(pair, name, *cohort) is None
    assert not has_mirror_checkpoint(row, key, retired, cohort, builder, accumulator)

    # A real post-retirement partial observation can still revoke the estimate.
    partial = root(45, sidecar=True)
    assert observe(partial, 3, newer + timedelta(seconds=1)) is partial
    assert has_mirror_checkpoint(builder.build_model().get_file(key), key, retired,
                                 LocalScanCohort(session, 3), builder, accumulator)


def test_mirror_checkpoint_requires_fresh_exact_local_object_and_remote_leaf():
    pair, name = "pair-a", "folder"
    cohort = LocalScanCohort("local-session", 4)
    started_at = datetime(2026, 1, 1)
    retired_at = started_at - timedelta(seconds=1)
    remote = SystemFile(name, 100, True)
    remote.path_pair_id = pair
    remote.add_child(SystemFile("part.bin", 100))
    staging = SystemFile(name, 50, True, is_staging=True)
    staging.path_pair_id = pair
    partial = SystemFile("part.bin", 50, is_staging=True)
    partial.status_sidecar_ready = True
    staging.add_child(partial)

    accumulator = _ProgressiveScanAccumulator(retain_remote_fingerprints=False)
    accumulator.apply([ScannerResult(
        started_at, [staging], scanned_path_pair_ids={pair}, generation=cohort.generation,
        is_progress=True, session_token=cohort.session, scan_started_at=started_at,
        root_scan_outcomes_by_pair={pair: {name: (True, True)}},
    )], {pair})
    file_id = ModelFile.build_file_id(name, pair)
    builder = ModelBuilder()
    builder.set_remote_files([remote])
    builder.adopt_local_root_scan_sources({file_id: (staging, *cohort)})
    file = builder.build_model().get_file(file_id)

    assert has_mirror_checkpoint(file, file_id, retired_at, cohort, builder, accumulator)
    assert not has_mirror_checkpoint(file, file_id, started_at, cohort, builder, accumulator)
    assert not has_mirror_checkpoint(file, file_id, retired_at, LocalScanCohort(cohort.session, 5), builder, accumulator)
    process = SimpleNamespace(session_token=cohort.session, generation=cohort.generation)
    with patch.object(accumulator, "current_root_scan_source_started_at",
                      wraps=accumulator.current_root_scan_source_started_at) as read_started_at:
        observed = describe_local_completion_proof(file, file_id, process, builder, accumulator, None)
    assert observed["local_root_proof_result"] is True
    assert observed["local_scan_alignment"]["builder_source_matches_accumulator"] is True
    read_started_at.assert_called_once_with(pair, name, *cohort)

    builder.adopt_local_root_scan_sources({file_id: (deepcopy(staging), *cohort)})
    assert not has_mirror_checkpoint(file, file_id, retired_at, cohort, builder, accumulator)
    builder.adopt_local_root_scan_sources({file_id: (staging, *cohort)})
    assert accumulator.confirm_local_deletion(pair, name, (), cohort.generation, cohort.session)
    assert not has_mirror_checkpoint(file, file_id, retired_at, cohort, builder, accumulator)
