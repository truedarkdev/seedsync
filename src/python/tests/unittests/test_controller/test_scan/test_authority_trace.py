from unittest.mock import Mock, patch

from common.breadcrumb_trace import opaque_trace_correlation
from controller.scan.authority_trace import record_remote_root_membership, select_remote_root_joins
from model import ModelFile
from system import SystemFile


def test_root_membership_uses_input_slots_and_one_normal_identity_per_selected_root():
    pairs = {pair: opaque_trace_correlation("scan-pair|" + pair) for pair in ("alpha", "beta")}
    current = SystemFile("current.bin", 1, False)
    current.path_pair_id = "beta"
    aliased = SystemFile("source.bin", 1, False)
    aliased.path_pair_id = "alpha"
    current_key, aliased_key = ("beta", current.name), ("alpha", "alias.bin")
    snapshot = {
        "invalid": current,
        ("other", "skip.bin"): SystemFile("skip.bin", 1, False),
        current_key: current,
        aliased_key: aliased,
        None: None,
        ("alpha", ""): current,
        ("alpha", "invalid.bin"): None,
        ("other", "outside.bin"): current,
        ("alpha", "too-late.bin"): current,
    }

    with patch.object(ModelFile, "build_file_id", wraps=ModelFile.build_file_id) as build:
        roots = select_remote_root_joins(snapshot, pairs)
        assert [(row.pair_index, row.key) for row in roots] == [(1, current_key), (0, aliased_key)]
        assert roots[0].model_file_id == roots[0].file_id
        assert build.call_count == 2
        assert roots[1].model_file_id != roots[1].file_id
        assert build.call_count == 3

    emitter = Mock()
    builder_lookup = Mock(side_effect=[None, RuntimeError("unavailable")])
    record_remote_root_membership(
        emitter, {"publication_id": 41, "model_version": 9}, pairs, roots, len(snapshot),
        filtered={aliased_key: aliased}, delta={aliased_key},
        reconciled=[current] + [None] * 7 + [aliased], builder_lookup=builder_lookup,
        model_codes={current_key: "r"}, remote_authority={"alpha"},
    )
    (source, message, details), metadata = emitter.record.call_args
    assert (source, message) == ("model_updater", "scan_root_membership_join")
    assert list(details.items()) == [
        ("schema", "scan_remote_root_membership.v1"),
        ("target_correlation", opaque_trace_correlation("scan-root-set|41")),
        ("publication_id", 41), ("model_version", 9),
        ("scoped_root_total", 9), ("selected_root_count", 2), ("omitted_root_count", 7),
        ("omitted_scope", "prefix_or_unselected_pairs"), ("selection", "scoped_iteration_prefix_8"),
        ("reconciled_scope", "delta_output"), ("pair_correlations", "".join(pairs.values())),
        ("root_pair_indexes", "10"),
        ("root_correlations", "".join(opaque_trace_correlation("scan-root|" + row.file_id) for row in roots)),
        ("root_state_codes", "aupmrfppuuut"),
    ]
    assert metadata["corr_id"] == metadata["flow_id"] == details["target_correlation"]
    assert [(row.file_id,) for row in roots] == [call.args for call in builder_lookup.call_args_list]
