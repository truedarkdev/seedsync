"""Inventory admission, per-pair coverage, and scoped publication through the real drain."""

from datetime import datetime
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from controller.scan.contract import ScannerResult
from controller.scan.final_visibility import FinalMoveVisibility
from controller.scan.intake import ProgressiveScanIntake, ScanSessionBinding, ScannerDrain, adopt_active_scan
from controller.scan.inventory import Inventory
from controller.scan.reconciliation import ReconciliationIntake
from controller.scan.scanner_process import ScannerProcess
from controller.scan_drain import _ensure_progressive_scan_state, file_inventory
from system import SystemFile


def root(pair, size, name="root"):
    file = SystemFile(name, size)
    file.path_pair_id = pair
    return file


def sample(pair, generation, files, *, session="run", complete=True, failed=False, targeted=True):
    full = complete and not failed
    return ScannerResult(
        datetime.now(), files, session_token=session, generation=generation,
        scanned_path_pair_ids={pair}, completed_path_pair_ids={pair} if full else set(),
        is_targeted_scan=targeted, is_progress=True, is_scan_final=complete, is_full_snapshot=full,
        full_snapshot_path_pair_ids={pair} if full else set(), failed=failed,
        unknown_path_pair_ids={pair} if failed else set(),
    )


def test_active_membership_retains_peers_without_replaying_old_evidence_to_command_checks():
    inventory = Inventory()
    visibility = FinalMoveVisibility()
    adopted = []

    def accept(result, session="run"):
        admission = inventory.active_result(result, session)
        assert admission is result
        adopt_active_scan(admission, visibility, adopted.append)
        return {(item.path_pair_id, item.name): item.size for item in adopted[-1]}

    peer, selected = ("b", "root"), ("a", "root")
    assert accept(sample("b", 3, [root("b", 3)])) == {peer: 3}
    before = inventory.snapshot("b")
    event = sample("a", 1, [root("a", 1)])
    assert accept(event) == {peer: 3, selected: 1}
    assert [item.path_pair_id for item in event.files] == ["a"]
    assert accept(sample("a", 2, [], complete=False)) == {peer: 3, selected: 1}
    assert accept(sample("a", 2, [root("a", 2)])) == {peer: 3, selected: 2}
    assert accept(sample("a", 3, [], failed=True)) == {peer: 3, selected: 2}
    assert inventory.snapshot("a").active == "failed"
    assert inventory.active_result(sample("a", 2, []), "run") is None
    assert accept(sample("a", 4, [])) == {peer: 3}
    assert inventory.snapshot("b") == before
    assert accept(sample("a", 4, [root("a", 5)], session="new"), "new") == {selected: 5}
    assert inventory.active_result(sample("b", 5, []), "new") is None
    assert inventory.snapshot("b").active == "unknown"
    empty = ScannerResult(datetime.now(), [], generation=5, session_token="new")
    assert accept(empty, "new") == {}


def test_controller_admits_only_bound_evidence_without_engine_or_presentation_dependencies():
    controller = SimpleNamespace()
    inventory = file_inventory(controller)
    local = _ensure_progressive_scan_state(controller, "local")
    remote = _ensure_progressive_scan_state(controller, "remote")
    assert local.inventory is inventory is remote.inventory
    process = ScannerProcess(SimpleNamespace(), 0, verbose=False, source="remote")
    try:
        def drain(event):
            process._ScannerProcess__publish_result(event)
            intake = ProgressiveScanIntake(process, "remote")
            return intake.apply(
                remote, ScanSessionBinding(process.session_token, remote.session_token), lambda: {"a", "b"},
                record_ingress=Mock(side_effect=RuntimeError), terminal_observer=Mock(side_effect=RuntimeError),
            )

        event = sample("a", 4, [root("a", 4)], session=process.session_token)
        event.producer = "local"
        assert drain(event).source == "remote"
        before = inventory.snapshot("a")
        assert before.remote == "complete" and before.local == "unknown"
        wrong = sample("a", 5, [], session=process.session_token)
        wrong.source = "local"
        assert drain(wrong) is None
        for rejected in (sample("a", 5, []), sample("a", 3, [], session=process.session_token),
                         sample("a", 6, [root("b", 9)], session=process.session_token)):
            assert drain(rejected) is None
        assert inventory.snapshot("a") == before
        assert remote.completed_pair_token("a") == (process.session_token, 4)
    finally:
        process.close_queues()


@pytest.mark.parametrize("side", ["local", "remote"])
def test_partial_reconciliation_does_not_visit_untouched_large_trees(side):
    controller = SimpleNamespace()
    inventory = file_inventory(controller)
    evidence = {k: _ensure_progressive_scan_state(controller, k) for k in ("local", "remote")}
    pairs = {"a", "b"}
    baseline = {}
    for key, accumulator in evidence.items():
        baseline[key] = accumulator.apply([
            sample("a", 1, [root("a", 1)]),
            sample("b", 1, [root("b", index, str(index)) for index in range(3000)]),
        ])

    def reconcile(results, standing):
        intake = ReconciliationIntake.observe(
            ScannerDrain(results.get("remote"), results.get("local"), None), evidence["local"], evidence["remote"],
            prior_reconciler=inventory, progressive=True, authoritative=standing, first_published=standing,
            session_replaced=False,
        )
        return intake.reconcile(pairs, lambda: "", pair_delta=True)

    assert reconcile(baseline, False).plan.final
    peer = inventory.snapshot("b")
    assert len(peer.roots) == 3000

    class Untouched(dict):
        def items(self):
            raise AssertionError("unrelated inventory traversed")

    for key in evidence:
        source = inventory.pair("b").side(key)
        source.committed = Untouched(source.committed)
        source.authority = Untouched(source.authority)
    event = sample("a", 2, [root("a", 2)], complete=False)
    result = evidence[side].apply([event], scoped_result=True)
    update = reconcile({side: result}, True)
    assert result.change.revisions == (("a", inventory.snapshot("a").revision),)
    assert result.change.touched == {("a", "root")}
    assert not result.change.committed
    assert update.touched == {("a", "root")}
    assert update.unknown == {"a"}
    assert update.plan.partial
    assert inventory.snapshot("b") == peer
    assert inventory.snapshot("a").revision > 2
    assert len(result.files) == 1



def test_configured_remote_scan_accepts_an_alternate_local_producer(tmp_path):
    from controller.scan import LocalScanner, MultiPathLocalScanner

    (tmp_path / "root").write_bytes(b"abc")
    scanner = MultiPathLocalScanner([LocalScanner(str(tmp_path), use_temp_file=False, path_pair_id="pair")])
    process = ScannerProcess(scanner, 0, verbose=False, source="remote")
    evidence = _ensure_progressive_scan_state(SimpleNamespace(), "remote")
    try:
        process.run_init()
        process.run_loop()
        intake = ProgressiveScanIntake(process, "remote")
        assert intake.events and all(event.producer == "local" and event.source == "remote" for event in intake.events)
        result = intake.apply(evidence, ScanSessionBinding(process.session_token, None), lambda: {"pair"})
        assert result.source == "remote"
        assert result.completed_path_pair_ids == {"pair"}
        assert evidence.completed_pair_root("pair", "root", (process.session_token, 1)).size == 3
    finally:
        process.close_queues()
