from types import SimpleNamespace
from unittest.mock import Mock

from controller.model_summary import ModelSummary, ModelSummaryRow


def test_summary_cache_refreshes_diagnostic_identity_and_keeps_wire_values_private():
    summary = ModelSummary("__legacy__")
    rows = Mock(return_value=(
        ModelSummaryRow("pair", "From Model", "downloading", "downloading", True, 50, 80, 52, 28, 7, 37),
    ))
    arguments = dict(
        model_version=7, inventory_revision=2, inventory={
            None: SimpleNamespace(file_count=3, size=219, state="up_to_date"),
        },
        configured_pairs={}, reconciled_local={"pair", None}, reconciled_remote={"pair"},
        unknown_local={"pair", 123}, rows=rows, max_age_seconds=5,
    )
    authority = {"publication_id": 1, "outcome": "adopt", "details": {"scope_count": 1}}
    first = summary.capture(now=10, scan_authority=authority, **arguments)
    outgoing = first.payload()
    outgoing["path_pairs"][1]["state_counts"]["downloading"] = 100
    outgoing["scan_authority"]["details"]["scope_count"] = 100
    authority["publication_id"] = 2
    refreshed = summary.capture(now=11, scan_authority=authority, **arguments).payload()

    rows.assert_called_once_with()
    assert first.payload()["scan_authority"]["publication_id"] == 1
    assert refreshed["scan_authority"] == {"publication_id": 2, "outcome": "adopt", "details": {"scope_count": 1}}
    legacy, pair = refreshed["path_pairs"]
    assert legacy["path_pair_id"] == "__legacy__"
    assert legacy["local_library_file_count"] == 3 and legacy["reconciled_local"]
    assert pair["path_pair_name"] == "From Model"
    assert not pair["reconciled_local"] and pair["reconciled_remote"]
    assert pair["state_counts"] == {"downloading": 1}
    assert (pair["remote_size"], pair["local_size"], pair["remaining_bytes"], pair["downloading_speed"]) == (80, 52, 22, 7)

    authority["details"]["scope_count"] = 2
    summary.capture(now=12, scan_authority=authority, **arguments)
    assert rows.call_count == 2
