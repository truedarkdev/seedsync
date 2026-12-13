from copy import deepcopy
from unittest.mock import Mock

import pytest

from common.breadcrumb_trace import opaque_trace_correlation
from common.completion_trace import CompletionTrace


ROOT = '["fixture-pair","fixture-root"]'


@pytest.fixture
def publication():
    return {
        "schema": "model_published_snapshot_transition.v1", "caller": "update_file_candidate", "basis": "base",
        "raw_state": "default", "before_state": "downloading", "after_state": "default",
        "before_download_progress": 60, "after_download_progress": 0,
        "before_display_transferred_size": 30, "after_display_transferred_size": None,
        "before_display_size_total": 50, "after_display_size_total": None,
        "before_local_size": None, "after_local_size": None, "before_coverage": False, "after_coverage": None,
        "explicit_stop": False, "overlay_present": False,
        "publication_context": {
            "schema": "model_route_floor_context.v1", "route": "active_delta", "pending": True,
            "floor_present": True, "floor_identity_match": True, "publication_present": True,
            "publication_identity_match": True, "floor_disposition": "applied",
        },
    }


@pytest.fixture
def local_join():
    return {
        "scan_side": "local", "local_scan_digest": "123456abcdef", "scan_generation": 1,
        "scan_final": False, "scan_final_known": True, "adopted": True, "root_present": True,
        "selected_root_omissions": False, "captured_monotonic_ns": 10,
        "p": {"m": "progressive", "so": "0abcdef012345678", "ao": None, "sp": False, "cp": None,
              "up": None, "tp": True, "tc": None, "ro": "unknown", "rf": False, "rs": None, "rc": "unknown"},
    }


def test_emitter_gets_owned_snapshot_and_existing_correlation(publication, local_join):
    sink = Mock()
    trace = CompletionTrace(sink)
    expected_publication, expected_join = deepcopy(publication), deepcopy(local_join)
    trace.provenance(ROOT, "published_state_rollback", (4, "get"), None, "info", publication)
    trace.scan_join(ROOT, "scan_root_adopted", local_join)
    publication["publication_context"]["route"] = "changed"
    local_join["p"]["m"] = "changed"

    before, adopted = sink.record.call_args_list
    assert before.args[:2] == ("controller", "model_completion_provenance")
    assert before.args[2]["publication_snapshot"] == expected_publication
    assert before.kwargs["corr_id"] == "completion:" + opaque_trace_correlation(ROOT)
    assert before.kwargs["flow_id"] == "completion-job:" + opaque_trace_correlation("4:get")
    assert adopted.args[2] == {"schema": "completion_scan_join.v1", "root": True, **expected_join}
    assert adopted.kwargs["corr_id"] == before.kwargs["corr_id"]
    assert adopted.kwargs["file_id"] is None


@pytest.mark.parametrize(("field", "malformed"), [
    ("caller", []), ("basis", {"x": 1}), ("raw_state", set()), ("before_download_progress", True),
    ("after_display_size_total", -(2**63)), ("before_local_size", 2**63), ("after_coverage", 0),
    ("overlay_present", None), ("source_path", "/private/value"),
])
def test_bad_publication_fields_emit_nothing(publication, field, malformed):
    sink = Mock()
    publication[field] = malformed
    CompletionTrace(sink).provenance(ROOT, "published_state_rollback", None, None, "info", publication)
    sink.record.assert_not_called()


@pytest.mark.parametrize(("field", "malformed"), [
    ("schema", "unexpected"), ("root", False), ("local_scan_digest", "/private/path"),
    ("scan_generation", True), ("scan_side", []), ("p", {"m": "progressive", "source_path": "/private/value"}),
])
def test_scan_join_rejects_bad_fields_instead_of_forwarding_them(local_join, field, malformed):
    sink = Mock()
    local_join[field] = malformed
    CompletionTrace(sink).scan_join(ROOT, "scan_root_adopted", local_join)
    sink.record.assert_not_called()


def test_malformed_nested_context_and_identity_fields_fail_closed(publication):
    sink = Mock()
    trace = CompletionTrace(sink)
    publication["publication_context"]["floor_disposition"] = []
    trace.provenance(ROOT, "published_state_rollback", None, None, "info", publication)
    trace.provenance(ROOT, [], None, None, "info")
    trace.provenance(ROOT, "identity_bound", None, (True, "mirror"), "info")
    trace.provenance(ROOT, "identity_bound", None, (1, "mirror"), {})
    trace.scan_join(ROOT, [], {})
    trace.child_hook(ROOT, {}, True, True)
    trace.child_hook(ROOT, "entered", True, 1)
    sink.record.assert_not_called()


def test_disabled_and_throwing_trace_are_inert(local_join):
    sink = Mock()
    trace = CompletionTrace(sink)
    for result, failure in ((False, None), (True, RuntimeError("gate"))):
        sink.is_effectively_enabled.return_value = result
        sink.is_effectively_enabled.side_effect = failure
        assert not trace.provenance_enabled("info")
        trace.provenance(ROOT, "identity_bound", None, (4, "get"), "info")
        trace.scan_join(ROOT, "scan_root_adopted", local_join)
        trace.child_hook(ROOT, "entered", True)
        sink.record.assert_not_called()

    sink.is_effectively_enabled.side_effect = None
    sink.record.side_effect = RuntimeError("collector")
    trace.provenance(ROOT, "identity_bound", None, (4, "get"), "info")
    trace.scan_join(ROOT, "scan_root_adopted", local_join)
    trace.child_hook(ROOT, "error", True)
    assert sink.record.call_count == 3
