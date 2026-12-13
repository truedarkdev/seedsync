"""The scan diagnostics consume a reconciliation without owning its result."""

from types import SimpleNamespace

import pytest

from common.breadcrumb_trace import opaque_trace_correlation
from controller.model_updater import ModelUpdater
from controller.scan.publication import JointScanPublication
from controller.scan.reconciliation import ReconciledScan, ScanSideState
from controller.scan.reconciliation_trace import record_reconciliation
from model import ModelFile
from system import SystemFile
from tests.unittests.test_controller import test_model_updater as updater_cases


def test_reconciliation_samples_once_with_distinct_pair_identity_and_bounded_output():
    root = SystemFile("selected-root", 42)
    root.path_pair_id = "left"
    left, right = ("left", root.name), ("right", root.name)
    local = ScanSideState({left: root}, {left: root, right: None}, {"right"}, {"left"})
    remote = ScanSideState({}, {}, set(), {"left", "right"})
    scan = ReconciledScan(JointScanPublication(True, True, True, False, False, True, frozenset()),
                          [root], [], set(), set(), set(), set(), local=local, remote=remote)
    rows = []
    trace = SimpleNamespace(record=lambda source, event, details, **meta: rows.append((details, meta)))
    sample = [(root.name, "left", None), (root.name, "right", None)]
    ids = [ModelFile.build_file_id(str(index), "other") for index in range(10)]
    record_reconciliation(trace, scan, SimpleNamespace(generation=7), None, sample, ids, [])
    facts = [row for row, meta in rows if "postmove_reconcile_phase" in row]
    assert len(facts) == 4 * 8
    assert all(row["postmove_reconcile_omitted"] and row["generation"] == 7 for row in facts)
    assert root.name not in repr(rows)

    def matching(pair):
        ref = opaque_trace_correlation(ModelFile.build_file_id(root.name, pair))
        return [row for row in facts if row["selected_root_ref"] == ref]

    assert [row["local_member"] for row in matching("left")] == [True, False, True, True]
    assert {row["local_input_entry"] for row in matching("left")} == {"present"}
    assert {row["local_input_entry"] for row in matching("right")} == {"known_none"}
    assert {row["local_pair_state"] for row in matching("right")} == {"incomplete"}
    assert not any(row["local_member"] for row in matching("right"))


@pytest.mark.parametrize("mode", ["off", "enabled", "error"])
def test_joint_diagnostics_do_not_own_scan_publication(mode):
    fixture = updater_cases.TestModelUpdater()
    controller, builder = fixture._make_progressive_update_controller(None, authoritative=False)
    for side in ("local", "remote"):
        result = fixture._progressive_final_result(side)
        process = fixture._progressive_process(side, [[result]])
        setattr(controller, "_Controller__" + side + "_scan_process", process)
    controller._Controller__current_process_final_publication_file_ids = {'root'}
    phases, selected = [], []

    def record(source, message, details, **meta):
        if message == "root_shape" and details.get("phase", "").startswith("reconcile_"):
            phases.append(details["phase"])
            if "postmove_reconcile_phase" in details:
                selected.append(details["selected_root_ref"])
            if mode == "error":
                raise RuntimeError("trace unavailable")

    controller._Controller__context.breadcrumb_trace = SimpleNamespace(
        is_effectively_enabled=lambda category, level="info": mode != "off" and category == "scan.root_shape",
        record=record,
    )
    ModelUpdater(controller).update()
    assert bool(phases) == (mode != "off")
    if mode == "enabled":
        assert selected == [opaque_trace_correlation("root")] * 4
    assert controller._Controller__progressive_joint_authoritative
    assert controller._Controller__reconciled_local_path_pair_ids == {None}
    assert controller._Controller__reconciled_remote_path_pair_ids == {None}
    builder.set_local_files.assert_called_once()
    builder.set_remote_files.assert_called_once()


def test_broken_policy_lookup_never_falls_back_to_record_only():
    class Broken:
        @property
        def is_effectively_enabled(self):
            raise RuntimeError("no policy")

        def is_enabled(self):
            pytest.fail("explicitly broken policy cannot fall back to the legacy gate")

    from common.breadcrumb_trace import breadcrumb_effectively_enabled

    assert not breadcrumb_effectively_enabled(Broken(), "scan.root_shape")
