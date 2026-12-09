from types import SimpleNamespace
from unittest.mock import Mock

from controller.model_summary import ModelSummary, ModelSummaryInputs, ModelSummaryRoot
from model import ModelFile


def test_summary_cache_refreshes_diagnostic_identity_and_keeps_wire_values_private():
    summary = ModelSummary("__legacy__")
    roots = Mock(return_value=(
        ModelSummaryRoot(
            path_pair_id="pair", path_pair_name="From Model", state=ModelFile.State.DOWNLOADING, is_dir=False,
            final_move_active=False, final_move_pending=False, final_move_succeeded=False,
            complete_local_coverage=False, explicitly_stopped=False, local_present=False,
            remote_has_transferable_content=True, display_size_total=80, display_transferred_size=52,
            remote_size=50, transferred_size=24, download_progress=None, current_child_active=False,
            local_size=None, startup_queued=False, effective_transferred=28, effective_speed=7, effective_eta=37,
        ),
    ))
    arguments = dict(
        model_version=7, inventory_revision=2, inventory={
            None: SimpleNamespace(file_count=3, size=219, state="up_to_date"),
        },
        configured_pairs={}, reconciled_local={"pair", None}, reconciled_remote={"pair"},
        unknown_local={"pair", 123}, roots=roots, max_age_seconds=5,
    )
    authority = {"publication_id": 1, "outcome": "adopt", "details": {"scope_count": 1}}
    captured = summary.capture(now=10, scan_authority=authority, **arguments)
    assert isinstance(captured, ModelSummaryInputs)
    first = summary.aggregate(captured)
    summary.remember(captured, first)
    outgoing = first.payload()
    outgoing["path_pairs"][1]["state_counts"]["downloading"] = 100
    outgoing["scan_authority"]["details"]["scope_count"] = 100
    authority["publication_id"] = 2
    refreshed = summary.capture(now=11, scan_authority=authority, **arguments).payload()

    roots.assert_called_once_with()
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
    assert roots.call_count == 2
