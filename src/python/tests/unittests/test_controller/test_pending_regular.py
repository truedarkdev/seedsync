"""Exercise scanner turnover, supersession and the active probe request contract."""

from datetime import datetime, timedelta

import pytest

from controller.pending_completion import PendingCompletions
from controller.pending_regular import RegularAuthority
from controller.placement_completion import MoveBinding, MoveFence
from controller.scan import ScannerResult
from model import ModelFile
from system import SystemFile


def _fixture(count=1):
    entries = [(f"part-{i:03}", "selected", None) for i in range(count)]
    pending = PendingCompletions(entries)
    binding = MoveBinding(2, 4, "/final", "/staging")
    for name, pair, _ in entries:
        pending.regular.retire(ModelFile.build_file_id(name, pair), name, pair, (17, "pget"), binding)
    authority = RegularAuthority("s", False, lambda *_: binding, pending.contains_scope, {})
    return pending, authority, sorted(pending.snapshot().file_ids)


def _proof(record):
    root = SystemFile(record.name, 5)
    root.path_pair_id = record.pair_id
    return dict(file_id=record.file_id, name=record.name, pair_id=record.pair_id,
                job=record.job, lifecycle=record.lifecycle, retired_at=record.retired_at, root=root,
                started_at=record.retired_at + timedelta(seconds=1), source_identity=(1,) * 6,
                root_authority={})


def _result(generation, proofs, session="s", failed=False):
    return ScannerResult(datetime.now(), [], generation=generation, session_token=session,
                         failed=failed, pending_regular_proofs=proofs)


@pytest.mark.parametrize("kind", ["get", "pget", "mirror", "destination_file", "unknown"])
def test_only_regular_native_jobs_admit_their_own_post_retirement_probe(kind):
    pending, authority, (key,) = _fixture()
    owner = pending.regular
    owner.discard(key)
    owner.retire(key, "part-000", "selected", (18, kind), authority.binding(key, "selected"))
    record = owner.record(key)
    if kind not in ("get", "pget"):
        assert record is None
        return
    assert record.job == (18, kind)
    other = "get" if kind == "pget" else "pget"
    owner.observe(_result(1, {key: dict(_proof(record), job=(18, other))}), 1, authority)
    assert owner.current(key, authority) is None
    owner.observe(_result(2, {key: _proof(record)}), 2, authority)
    assert owner.current(key, authority)["job"] == (18, kind)


def test_batches_cover_the_entire_pending_set_even_when_the_previous_scan_is_excluded():
    pending, authority, ids = _fixture(96)
    owner = pending.regular
    batches, wakes = [], []
    owner.observe(None, 0, authority)
    for generation in range(1, 5):
        owner.schedule(authority, batches.append, lambda: wakes.append(True))
        batch = batches[-1]
        assert len(batch) == 32
        assert all(owner.requested(record) for record in batch)
        assert all(owner.current(r.file_id, authority) is None for r in batch)
        result = _result(generation, {r.file_id: _proof(r) for r in batch})
        owner.observe(result, generation, authority)
        assert all(owner.current(r.file_id, authority) for r in batch)
        assert all("scan_session" not in p for p in result.pending_regular_proofs.values())
        owner.observe(result, generation, authority)
    assert [r.file_id for batch in batches[:3] for r in batch] == ids
    assert batches[3] == batches[0]
    assert len(wakes) == 4


@pytest.mark.parametrize("change", ["file_id", "name", "pair_id", "job", "lifecycle", "root",
                                    "source_identity", "root_authority", "retired_at", "started_at"])
def test_malformed_proof_never_suppresses_reissue(change):
    pending, authority, (key,) = _fixture()
    owner = pending.regular
    record = owner.record(key)
    proof = _proof(record)
    proof[change] = record.retired_at if change == "started_at" else None
    owner.observe(_result(1, {key: proof}), 1, authority)
    assert not owner.has_proof(key)
    sent = []
    owner.schedule(authority, sent.append, lambda: None)
    assert sent == [[record]]


def test_receipt_requires_current_job_paths_session_and_exact_own_fence():
    pending, authority, (key,) = _fixture()
    owner = pending.regular
    proof = _proof(owner.record(key))
    owner.observe(_result(3, {key: proof}), 3, authority)
    receipt = owner.current(key, authority)
    assert receipt
    for stale in (_result(2, {}), _result(3, {}), _result(5, {}), _result(4, {}, session="old")):
        owner.observe(stale, 4, authority)
        assert owner.current(key, authority) is receipt
    assert owner.current(key, authority._replace(refreshing=True)) is None
    for binding in (MoveBinding(3, 4, "/final", "/staging"), MoveBinding(2, 5, "/final", "/staging"),
                    MoveBinding(2, 4, "/changed", "/staging"), MoveBinding(2, 4, "/final", "/other")):
        assert owner.current(key, authority._replace(binding=lambda *_, value=binding: value)) is None
    fence = MoveFence("selected", "part-000", 5, 6)
    authority.fences[fence[:2]] = {6: (5, "pending", None)}
    assert owner.current(key, authority) is None
    assert owner.current(key, authority, fence) is receipt
    authority.fences[fence[:2]][7] = (5, "pending", None)
    assert owner.current(key, authority, fence) is None
    authority.fences.clear()
    owner.observe(_result(4, {key: proof}, failed=True), 4, authority)
    assert not owner.has_proof(key)
    owner.observe(_result(5, {key: proof}), 5, authority)
    assert owner.current(key, authority)
    owner.observe(None, 0, authority._replace(session="new"))
    assert not owner.has_proof(key)


def test_observation_wakes_only_a_displayed_retirement_after_its_own_probe():
    pending, authority, (first, second) = _fixture(2)
    owner = pending.regular
    owner.observe(None, 0, authority)
    for key in (first, second):
        record = owner.record(key)
        owner.retire(key, record.name, record.pair_id, (18, "get"), authority.binding(key, record.pair_id))
    owner.schedule(authority, lambda _: None, lambda: None)
    assert owner.hold_for_observation(first, authority)
    older = _result(1, {})
    older.scan_started_at = owner.record(first).retired_at - timedelta(seconds=1)
    assert not owner.observe(older, 1, authority)
    owner.schedule(authority, lambda _: None, lambda: None)
    assert owner.hold_for_observation(first, authority)
    empty = _result(2, {})
    empty.scan_started_at = owner.record(second).retired_at + timedelta(seconds=1)
    assert owner.observe(empty, 2, authority)
    owner.schedule(authority, lambda _: None, lambda: None)
    assert not owner.hold_for_observation(first, authority)
    second_record = owner.record(second)
    owner.retire(second, second_record.name, second_record.pair_id, (19, "get"),
                 authority.binding(second, second_record.pair_id))
    owner.schedule(authority, lambda _: None, lambda: None)
    unused = _result(3, {})
    unused.scan_started_at = owner.record(second).retired_at + timedelta(seconds=1)
    assert not owner.observe(unused, 3, authority)
    assert not owner.hold_for_observation(second, authority)


def test_takeover_and_discard_remove_only_matching_retirement():
    pending, authority, (left, right) = _fixture(2)
    owner = pending.regular
    owner.observe(_result(1, {key: _proof(owner.record(key)) for key in (left, right)}), 1, authority)
    owner.take_over(left, 16)
    assert owner.current(left, authority)
    owner.take_over(left, 17)
    assert owner.record(left) is None and not owner.has_proof(left)
    assert owner.current(right, authority)
    pending.discard(right)
    assert owner.record(right) is None and not owner.has_proof(right)


def test_refresh_never_displaces_an_unproved_file_or_exceeds_the_probe_limit():
    pending, authority, keys = _fixture(40)
    owner = pending.regular
    ready = keys[:32]
    owner.observe(_result(1, {key: _proof(owner.record(key)) for key in ready}), 1, authority)
    batches, wakes = [], []
    owner.schedule(authority, batches.append, lambda: wakes.append(True))
    owner.schedule(authority, pytest.fail, pytest.fail)
    sent = [record.file_id for record in batches[0]]
    assert sent[:8] == keys[32:]
    assert len(set(sent)) == len(sent) == 32 and wakes == [True]
    owner.observe(_result(2, {key: _proof(owner.record(key)) for key in sent}), 2, authority)
    owner.schedule(authority, batches.append, lambda: wakes.append(True))
    following = [record.file_id for record in batches[1]]
    assert set(following[:8]) == set(keys) - set(sent)
    assert len(set(following)) == len(following) == 32 and wakes == [True, True]


def test_retired_file_is_reobserved_when_first_proof_arrives_between_polls(tmp_path):
    from controller.scan import MultiPathActiveScanner, ScannerProcess

    pending, _, (key,) = _fixture()
    owner = pending.regular
    stage, final = tmp_path / "stage", tmp_path / "final"
    stage.mkdir()
    final.mkdir()
    record = owner.record(key)
    path = stage / record.name
    path.write_bytes(b"payload")
    binding = MoveBinding(2, 4, str(final), str(stage))
    owner.retire(key, record.name, record.pair_id, record.job, binding)
    scanner = MultiPathActiveScanner({"selected": str(stage)}, use_temp_file=False)
    process = ScannerProcess(scanner, 1, False)
    authority = RegularAuthority(process.session_token, False, lambda *_: binding, pending.contains_scope, {})
    wakes = []

    def observe():
        owner.schedule(authority, scanner.set_pending_regular_requests, lambda: wakes.append(True))
        process._ScannerProcess__run_inline_scan()
        assert not owner.observe(process.pop_latest_result(), process.generation, authority)
        return owner.current(key, authority)

    try:
        process.run_init()
        owner.observe(None, 0, authority)
        first = observe()
        assert first and first["scan_generation"] == 1
        # Placement cannot proceed until the current status poll returns.
        # A normal scanner tick must produce new proof, never reuse the old one.
        second = observe()
        assert second and second["scan_generation"] == 2 and second is not first
        assert second["source_identity"] == first["source_identity"]
        assert wakes == [True]
        (stage / (record.name + ".lftp-pget-status")).write_bytes(b"pending")
        assert observe() is None
        assert not owner.has_proof(key) and wakes == [True]
        owner.schedule(authority, scanner.set_pending_regular_requests, lambda: wakes.append(True))
        assert wakes == [True, True]
    finally:
        process.close_queues()


def test_only_new_proof_for_deferred_move_wakes_once():
    pending, authority, (key, peer) = _fixture(2)
    owner = pending.regular
    proof, other = _proof(owner.record(key)), _proof(owner.record(peer))
    initial = _result(1, {key: proof, peer: other})
    assert not owner.observe(initial, 1, authority)
    owner.defer_move(key)
    assert not owner.observe(None, 1, authority)
    assert not owner.observe(initial, 1, authority)
    assert not owner.observe(_result(2, {key: proof}, session="stale"), 2, authority)
    assert not owner.observe(_result(2, {peer: other, key: dict(proof, lifecycle=0)}), 2, authority)
    assert owner.observe(_result(3, {key: proof}), 3, authority)
    assert not owner.observe(_result(4, {key: proof}), 4, authority)
    owner.defer_move(key)
    record = owner.record(key)
    owner.retire(key, record.name, record.pair_id, (18, "pget"), authority.binding(key, record.pair_id))
    assert not owner.observe(_result(5, {key: _proof(owner.record(key))}), 5, authority)
