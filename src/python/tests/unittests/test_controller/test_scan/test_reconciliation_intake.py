from datetime import datetime
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from controller.scan.final_visibility import FinalMoveVisibility
from controller.scan.intake import ProgressiveScanIntake, ScannerDrain, ScanSessionBinding, adopt_active_scan
from controller.scan.progressive import _ProgressiveScanAccumulator
from controller.scan.reconciliation import ReconciliationIntake
from controller.scan.scanner_process import ScannerProcess, ScannerResult
from controller.model_builder import ModelBuilder
from controller.model_updater import ModelUpdater
from model import ModelFile
from system import SystemFile
from tests.unittests.test_controller import test_model_updater as fixtures


def _file(pair, size):
    file = SystemFile("root", size, False)
    file.path_pair_id = pair
    return file


def _offer(process, generation, pairs, files, *, partial=False, failed=False):
    result = ScannerResult(
        datetime.now(), files, generation=generation, session_token=process.session_token,
        scanned_path_pair_ids=pairs, is_progress=True, is_scan_final=not partial, failed=failed,
        completed_path_pair_ids=set() if partial or failed else pairs,
        unknown_path_pair_ids=pairs if failed else set(),
        is_full_snapshot=not partial and not failed,
        full_snapshot_path_pair_ids=set() if partial or failed else pairs,
    )
    process._ScannerProcess__publish_result(result)


def test_ordered_real_drains_join_late_partial_and_failed_scopes_without_retiring_peer():
    pairs = {"selected", "peer"}
    scanners = {side: ScannerProcess(SimpleNamespace(), interval_in_ms=0, verbose=False)
                for side in ("remote", "local", "active")}
    evidence = {side: _ProgressiveScanAccumulator(retain_remote_fingerprints=side == "remote")
                for side in ("remote", "local")}
    order = []
    reconciler = None

    def drain_side(side):
        order.append(side)
        scanner = scanners[side]
        intake = ProgressiveScanIntake(scanner, side)
        accumulator = evidence[side]
        binding = ScanSessionBinding(scanner.session_token, accumulator.session_token)
        return intake.apply(accumulator, binding, lambda: pairs)

    def reconcile(*, standing):
        nonlocal reconciler
        order.clear()

        def drain_active():
            order.append("active")
            return scanners["active"].pop_latest_result()

        drained = ScannerDrain.take(drain_side, drain_active, sources_drained=lambda *_: order.append("sources"))
        intake = ReconciliationIntake.observe(
            drained, evidence["local"], evidence["remote"], prior_reconciler=reconciler,
            progressive=standing, authoritative=standing, first_published=standing, session_replaced=False,
        )
        assert order == ["remote", "local", "sources", "active"]
        reconciler = intake.reconciler
        return drained, intake.reconcile(pairs, lambda: "", pair_delta=True)

    try:
        _offer(scanners["local"], 1, pairs, [_file("selected", 2), _file("peer", 3)])
        _offer(scanners["remote"], 1, pairs, [_file("selected", 10), _file("peer", 20)])
        _, baseline = reconcile(standing=False)
        assert baseline.plan.final and not baseline.unknown
        assert {file.path_pair_id: file.size for file in baseline.local_files} == {"selected": 2, "peer": 3}

        _offer(scanners["local"], 2, {"selected"}, [_file("selected", 4)], partial=True)
        _, partial = reconcile(standing=True)
        assert not partial.plan.final and partial.unknown == {"selected"}
        assert evidence["local"].completed_pair_token("peer") == (scanners["local"].session_token, 1)

        _offer(scanners["local"], 3, {"selected"}, [], failed=True)
        _, failure = reconcile(standing=True)
        assert failure.unknown == {"selected"} and not failure.plan.final

        _offer(scanners["local"], 2, {"selected"}, [_file("selected", 99)])
        _offer(scanners["remote"], 2, {"peer"}, [_file("peer", 21)])
        _offer(scanners["active"], 1, {"peer"}, [_file("peer", 8)])
        drained, peer = reconcile(standing=True)
        assert drained.local is None and [file.size for file in drained.active.files] == [8]
        assert peer.unknown == {"selected"}
        assert {file.path_pair_id: file.size for file in peer.local_files} == {"peer": 3}
        assert {file.path_pair_id: file.size for file in peer.remote_files} == {"peer": 21}
    finally:
        for scanner in scanners.values():
            scanner.close_queues()


def test_authoritative_idle_intake_keeps_exclusions_lazy_and_resets_session_credit():
    drains = ScannerDrain(None, None, None)
    excludes = Mock(return_value="")
    standing = ReconciliationIntake.observe(
        drains, None, None, prior_reconciler=None, progressive=True, authoritative=True,
        first_published=True, session_replaced=False,
    )
    assert not standing.reconcile({"peer"}, excludes, pair_delta=True).plan.allowed
    excludes.assert_not_called()
    replaced = ReconciliationIntake.observe(
        drains, None, None, prior_reconciler=standing.reconciler, progressive=True, authoritative=True,
        first_published=True, session_replaced=True,
    )
    assert not replaced.authoritative and not replaced.first_published
    assert replaced.reconciler is standing.reconciler
    idle = replaced.reconcile({"peer"}, excludes, pair_delta=True)
    assert not idle.plan.allowed and idle.unknown == {"peer"}
    excludes.assert_not_called()

    # Credit expires immediately. The next actual observation, rather than
    # a progress-only tick, must use the current exclusion rules.
    excludes.return_value = "root"
    source = ScannerResult(
        datetime.now(), [_file("peer", 7)], generation=1, session_token="new",
        scanned_path_pair_ids={"peer"}, completed_path_pair_ids={"peer"},
        is_progress=True, is_scan_final=True,
    )
    resumed = ReconciliationIntake.observe(
        ScannerDrain(source, None, None), None, None, prior_reconciler=replaced.reconciler,
        progressive=True, authoritative=False, first_published=False, session_replaced=False,
    )
    observed = resumed.reconcile({"peer"}, excludes, pair_delta=True)
    excludes.assert_called_once_with()
    assert ("peer", "root") in observed.remote_before_exclusions
    assert not observed.remote.snapshot and not observed.remote_files
    assert observed.unknown == {"peer"}


def test_failed_active_result_keeps_final_fence_and_peer_even_when_observer_raises():
    selected_id = ModelFile.build_file_id("root", "selected")
    visibility = FinalMoveVisibility(awaiting_scan={selected_id})
    peer = _file("peer", 3)
    result = ScannerResult(datetime.now(), [peer], failed=True)
    adopt = Mock()
    trace = Mock(side_effect=RuntimeError("trace rejected"))
    adopt_active_scan(result, visibility, adopt, observe=trace)
    adopt.assert_called_once_with([peer])
    assert visibility.awaiting_scan == {selected_id}
    assert trace.call_args.args[1] is True

    adopt.side_effect = ValueError("active setter rejected")
    with pytest.raises(ValueError, match="active setter rejected"):
        adopt_active_scan(result, visibility, adopt, observe=trace)
    assert trace.call_args.args[1] is False and visibility.awaiting_scan == {selected_id}


def test_partial_source_plan_keeps_unknown_siblings_and_requires_the_live_side_session():
    enabled = {"local-only", "remote-only", "shared"}

    def completed(session, pairs, size):
        evidence = _ProgressiveScanAccumulator()
        event = ScannerResult(
            datetime.now(), [_file(pair, size) for pair in pairs], session_token=session, generation=2,
            scanned_path_pair_ids=pairs, completed_path_pair_ids=pairs, is_progress=True,
            is_full_snapshot=True, full_snapshot_path_pair_ids=pairs,
        )
        return evidence, evidence.apply([event], enabled)

    local, local_result = completed("local", {"local-only", "shared"}, 3)
    remote, remote_result = completed("remote", {"remote-only", "shared"}, 8)
    intake = ReconciliationIntake.observe(
        ScannerDrain(remote_result, local_result, None), local, remote, prior_reconciler=None,
        progressive=True, authoritative=False, first_published=False, session_replaced=False,
    )
    scan = intake.reconcile(enabled, lambda: "", pair_delta=True)
    unknown = {"local-only", "remote-only"}
    assert scan.plan.first_partial and scan.unknown == unknown
    effect = intake.source_plan(scan, waiting=False, replace_completed=True, read_session=lambda side: side,
                                read_unknown=lambda: enabled)
    assert effect.first_published and not effect.authoritative and not effect.whole and effect.scoped is None
    changes = {change.pair_id: change for change in effect.completed}
    assert changes["shared"].unknown_local == unknown
    assert changes["local-only"].remote is None
    assert changes["remote-only"].local is None and changes["remote-only"].unknown_local is None
    assert changes["local-only"].adoption == (("local", 2), None)
    assert changes["remote-only"].adoption == (None, ("remote", 2))
    assert intake.reconciled_pairs((), (), local_replaced=False, remote_replaced=False) == (
        {"local-only", "shared"}, {"remote-only", "shared"},
    )

    read_unknown = Mock(return_value=enabled)
    stale = intake.source_plan(scan, waiting=True, replace_completed=True,
                               read_session=lambda side: "replaced" if side == "local" else side, read_unknown=read_unknown)
    assert not stale.first_published
    assert {change.pair_id for change in stale.completed} == {"remote-only", "shared"}
    assert all(change.local is None for change in stale.completed)
    read_unknown.assert_not_called()


@pytest.mark.parametrize("with_pair_fallback", [True, False])
def test_updater_scoped_renderer_decline_preserves_peer_sources_and_unknown_state(with_pair_fallback):
    builder = ModelBuilder()
    selected, peer = "pair-a", "pair-b"
    initial, untouched = _file(selected, 1), _file(peer, 2)
    builder.set_local_files([initial, untouched])
    builder.set_remote_files([initial, untouched])
    builder.set_unknown_local_path_pair_ids({peer})
    model = builder.build_model()
    selected_id = ModelFile.build_file_id(initial.name, selected)
    peer_id = ModelFile.build_file_id(untouched.name, peer)
    peer_before = model.get_file(peer_id)
    peer_version = model.scope_version(peer)

    def final(size):
        return ScannerResult(
            datetime.now(), [_file(selected, size)], scanned_path_pair_ids={selected},
            completed_path_pair_ids={selected}, is_progress=True, is_full_snapshot=True,
            full_snapshot_path_pair_ids={selected},
        )

    controller, _ = fixtures.TestModelUpdater()._make_progressive_update_controller(
        final(30), local_scan=final(30), model_builder=builder, model=model,
    )
    controller._Controller__path_pairs_by_id = {selected: Mock(), peer: Mock()}
    builder.build_authoritative_pair_roots = Mock(return_value=None)
    fallback = Mock(wraps=builder.replace_completed_pair_sources_for_full_rebuild)
    builder.replace_completed_pair_sources_for_full_rebuild = fallback if with_pair_fallback else None
    builder.set_local_files = Mock(wraps=builder.set_local_files)
    builder.set_remote_files = Mock(wraps=builder.set_remote_files)

    ModelUpdater(controller).update()

    if with_pair_fallback:
        builder.build_authoritative_pair_roots.assert_called_once()
        fallback.assert_called_once()
        assert fallback.call_args.args[0] == selected
        assert model.get_file(selected_id).local_size == 30
    else:
        builder.build_authoritative_pair_roots.assert_not_called()
        fallback.assert_not_called()
    # A later publication may use full setters, but only with the peer intact.
    for setter in (builder.set_local_files, builder.set_remote_files):
        assert all(any(file.path_pair_id == peer and file.size == 2 for file in call.args[0])
                   for call in setter.call_args_list)
    assert model.get_file(peer_id) is peer_before and model.scope_version(peer) == peer_version
    assert builder.unknown_local_path_pair_ids_snapshot() == {peer}
