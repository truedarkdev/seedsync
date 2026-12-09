from copy import deepcopy
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from controller.model_builder import ModelBuilder
from controller.pending_completion_proof import (
    ActiveCheckpoints, CompletionBlocker, CompletionScope, LocalScanCohort,
    describe_local_completion_proof, has_mirror_checkpoint,
)
from controller.scan import ScannerResult
from controller.scan.progressive import _ProgressiveScanAccumulator
from model import ModelFile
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
