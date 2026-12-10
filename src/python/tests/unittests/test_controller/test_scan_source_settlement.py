from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime
from threading import Event
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from controller.scan import ScannerProcess, ScannerResult
from controller.scan.progressive import _ProgressiveScanAccumulator
from controller.scan.source_settlement import (
    OverlayScans, PairSourceAdoption, RemoteRefreshOverlay, SourceSettlementWave,
    collect_local_root_sources, completed_pair_sources,
)
from system import SystemFile


A, B = "pair-a", "pair-b"
PAIRS = {A, B}


def _scanner():
    return ScannerProcess(SimpleNamespace(), interval_in_ms=0, verbose=False)


def _admit(process, pairs):
    with process.root_scan_admission_lock:
        return process._ScannerProcess__admit_scan_generation_locked(pairs)


def _result(process, accumulator, pairs, generation, *, final, files=()):
    return accumulator.apply([ScannerResult(
        datetime.now(), list(files), scanned_path_pair_ids=pairs,
        generation=generation, session_token=process.session_token, is_progress=True,
        is_scan_final=final, completed_path_pair_ids=pairs if final else set(),
        unknown_path_pair_ids=set() if final else pairs,
        is_full_snapshot=final, full_snapshot_path_pair_ids=pairs if final else set(),
    )], PAIRS)


@pytest.mark.parametrize("later", ("current", "newer_local", "newer_remote", "expired"))
def test_remote_recheck_preserves_unknown_while_scanner_is_held_and_requires_current_token(later):
    local, remote = _scanner(), _scanner()
    local_evidence = _ProgressiveScanAccumulator(retain_remote_fingerprints=False)
    remote_evidence = _ProgressiveScanAccumulator()
    local_first = _admit(local, PAIRS)
    remote_first = _admit(remote, PAIRS)
    _result(local, local_evidence, PAIRS, local_first, final=True)
    _result(remote, remote_evidence, PAIRS, remote_first, final=True)
    local_token = local.session_token, local_first
    remote_generation = _admit(remote, {A})
    partial = _result(remote, remote_evidence, {A}, remote_generation, final=False)
    new_remote = remote.session_token, remote_generation
    token_map = {"local": {A: local_token, B: local_token}, "remote": {A: new_remote}}
    owner = RemoteRefreshOverlay()

    def publish(prior, wave, remote_result, now):
        with ExitStack() as admission, patch("controller.scan.source_settlement.monotonic", return_value=now):
            result = owner.settle(
                prior, wave, PAIRS, OverlayScans(local, remote, local_evidence, remote_evidence,
                                                token_map, None, remote_result), admission, recheck_seconds=30,
            )
            if A in prior and A not in result.unknown:
                assert local.root_scan_admission_lock._is_owned()
                assert remote.root_scan_admission_lock._is_owned()
            return result

    assert publish({B}, SourceSettlementWave(True, {A}, PAIRS, set(), {}, False), partial, 1) == (PAIRS, True)
    final = _result(remote, remote_evidence, {A}, remote_generation, final=True)
    committed = SourceSettlementWave(True, set(), PAIRS, set(), {
        A: PairSourceAdoption(remote=new_remote), B: PairSourceAdoption(local=local_token),
    }, False)

    entered, release = Event(), Event()

    def hold_remote():
        with remote.root_scan_admission_lock:
            entered.set()
            assert release.wait(5)

    with ThreadPoolExecutor(max_workers=2) as pool:
        holder = pool.submit(hold_remote)
        try:
            assert entered.wait(2)
            waiting = pool.submit(publish, PAIRS, committed, final, 2).result(timeout=2)
            assert waiting.unknown == {A}
            assert owner.has_rechecks()
        finally:
            release.set()
        holder.result()

    if later == "newer_remote":
        _admit(remote, {A})
    elif later == "newer_local":
        _admit(local, {A})
    quiet = SourceSettlementWave(False, set(), PAIRS, set(), {}, False)
    outcome = publish({A}, quiet, None, 33 if later == "expired" else 3)
    assert outcome.unknown == (set() if later == "current" else {A})
    assert not owner.has_rechecks()
    if later == "expired":
        # Replay of the same completed source cannot rearm the expired receipt.
        assert publish({A}, committed, final, 34).unknown == {A}


def test_completed_empty_bucket_is_distinct_from_unadopted_peer():
    process, evidence = _scanner(), _ProgressiveScanAccumulator(retain_remote_fingerprints=False)
    generation = _admit(process, {A})
    result = _result(process, evidence, {A}, generation, final=True)
    assert completed_pair_sources(result, evidence, process.session_token) == {
        A: ((process.session_token, generation), []),
    }
    assert completed_pair_sources(result, evidence, "old-session") == {}


def test_root_source_plan_keeps_peer_proof_while_excluding_reserved_root():
    evidence = _ProgressiveScanAccumulator(retain_remote_fingerprints=False)
    root = SystemFile("folder", 0, True)
    prepared = {"reserved": (root, "local", 1), "peer": (root, "local", 1)}
    with patch.object(evidence, "current_root_scan_sources", return_value=prepared):
        plan = collect_local_root_sources(True, evidence, "reserved")
    assert plan.input_known
    assert plan.sources == {"peer": prepared["peer"]}
    assert "reserved" in prepared
