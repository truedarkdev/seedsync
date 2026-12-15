"""Root witness ownership, bounded payloads, and real Builder integration."""

from types import SimpleNamespace
from unittest.mock import Mock, patch

from common.breadcrumb_trace import opaque_trace_correlation, trace_session_digest
from controller.input_arbitration_witness import (
    InputArbitrationWitness, InputWitnessSources, InputWitnessTelemetry,
)
from controller.model_builder import ModelBuilder
from model import ModelFile
from system import SystemFile


_MTIME = 1_700_000_000_000_000_000


def _emitter():
    rows = []

    def record(_source, message, details, **envelope):
        if message == "input_arbitration_witness":
            rows.append((details, envelope))

    return SimpleNamespace(
        is_effectively_enabled=lambda category, _level: category == "scan.authority", record=record,
    ), rows


def _rows(rows, phase):
    return [details for details, _ in rows if details["phase"] == phase]


def _new_witness(targets, local, proofs, *, numeric=None):
    sink, rows = _emitter()
    observer = InputArbitrationWitness(
        sink, targets, InputWitnessSources(local.get, {}, proofs.get),
        InputWitnessTelemetry({}, numeric, lambda file_id: None, set(), False),
    )
    return observer, rows


def test_split_witness_is_scoped_to_root_even_when_remote_leaf_object_is_shared():
    remote = SystemFile("file.bin", 7, mtime_ns=_MTIME)
    local = SystemFile("file.bin", 7, mtime_ns=_MTIME)
    owner, rows = _new_witness(("root-a", "root-b"), {}, {})
    observer = owner.split_observer("root-a")
    observer.split_leaf(remote, local, True)
    owner.split_observer("root-b").cached_collision(remote, local, True)

    for root in ("root-b", "root-a"):
        sample = owner.begin_root(root, remote, local)
        owner.record_leaf(sample, remote, ModelFile("file.bin", False))
    cached, compared = _rows(rows, "remote_leaf_fill")
    assert cached["root_id"] == opaque_trace_correlation("root-b")
    assert cached["split_candidate"]["provenance"] == "cached_effective_input"
    assert cached["split_candidate"]["strict_verified"] is None
    assert compared["root_id"] == opaque_trace_correlation("root-a")
    assert compared["split_candidate"]["provenance"] == "split_candidate_local"
    assert compared["split_candidate"]["strict_verified"] is True


def test_stale_local_proof_has_no_generation_or_binding_in_the_rendered_row():
    old = SystemFile("root", 7)
    current = SystemFile("root", 8)
    owner, rows = _new_witness(("root",), {"root": current}, {"root": ("scanner-session", 19, old)})
    sample = owner.begin_root("root", None, current)
    owner.record_root(sample, ModelFile("root", False))

    receipt, = _rows(rows, "root_source")
    fill, = _rows(rows, "root_fill")
    assert receipt["p"] == {
        "lo": opaque_trace_correlation(f"system-root-object|{id(current)}"),
        "ps": trace_session_digest("scanner-session"),
        "pb": False,
    }
    assert fill["local_proof_generation"] is None and not fill["local_proof_generation_known"]


def test_numeric_credit_tracks_only_the_selected_root_and_stays_out_of_public_facts():
    numeric = SimpleNamespace(select_numeric_subject=Mock(), record_numeric=Mock())
    owner, rows = _new_witness(("root",), {}, {}, numeric=numeric)
    sample = owner.begin_root("root", None, None)
    sample.credit.live = True
    sample.credit.root_bytes = 12
    sample.credit.descendant("peer", 100, True, False)
    sample.credit.descendant("root", 3, True, False)
    sample.credit.descendant("root", 4, False, False)
    sample.credit.descendant("root", 7, False, True)
    owner.record_root(sample, ModelFile("root", False))

    subject, phase, data = numeric.record_numeric.call_args.args
    assert (subject, phase) == (opaque_trace_correlation("root"), "builder")
    assert {key: data[key] for key in ("live_root_bytes", "live_descendant_bytes", "nonlive_descendant_bytes",
                                       "blocked_descendant_bytes")} == {
        "live_root_bytes": 12, "live_descendant_bytes": 3, "nonlive_descendant_bytes": 4,
        "blocked_descendant_bytes": 7,
    }
    fill, = _rows(rows, "root_fill")
    assert "live_credit" not in fill
    assert "live_descendant_bytes" not in fill


def test_cached_builder_source_witness_rereads_only_exact_local_at_a_proof_rebind():
    builder = ModelBuilder()
    prior = SystemFile("root", 7, True)
    source = SystemFile("root", 7, True)
    prior.path_pair_id = source.path_pair_id = "pair"
    root = ModelFile.build_file_id("root", "pair")
    builder.set_local_files([prior])
    builder.adopt_local_root_scan_sources({root: (prior, "session-a", 1)})
    emitter, rows = _emitter()
    builder.set_stop_resume_trace_breadcrumb(emitter)
    before = builder.build_model(diagnostic_target_root_ids=(root,))
    builder.adopt_local_root_scan_sources({root: (source, "session-b", 2)})

    with patch.object(builder, "_ModelBuilder__local_file", wraps=builder._ModelBuilder__local_file) as local, patch.object(
            builder, "_ModelBuilder__remote_file", side_effect=AssertionError("cached source receipt read Remote"),
    ):
        assert builder.build_model(diagnostic_target_root_ids=(root,)) is before
    local.assert_called_once_with(root)
    first, second = _rows(rows, "root_source")
    assert first["p"]["lo"] == opaque_trace_correlation(f"system-root-object|{id(prior)}")
    assert second["p"] == {
        "lo": opaque_trace_correlation(f"system-root-object|{id(source)}"),
        "ps": trace_session_digest("session-b"),
        "pb": True,
    }
    assert len(_rows(rows, "root_fill")) == 1


def test_builder_skips_witnessing_disjoint_leaves_and_preserves_omission_counts():
    builder = ModelBuilder()
    wanted = SystemFile("wanted", 1, True)
    wanted.add_child(SystemFile("leaf.bin", 1))
    peer = SystemFile("peer", 400, True)
    for index in range(400):
        peer.add_child(SystemFile(f"part-{index}", 1))
    builder.set_remote_files([peer, wanted])
    emitter, rows = _emitter()
    builder.set_stop_resume_trace_breadcrumb(emitter)
    original = InputArbitrationWitness.record_leaf
    with patch.object(InputArbitrationWitness, "record_leaf", autospec=True, side_effect=original) as record:
        model = builder.build_model(diagnostic_target_root_ids=("wanted",))

    assert model.get_file("peer").child_count == 400
    record.assert_called_once()
    summary, = _rows(rows, "summary")
    assert (summary["root_rows_sampled"], summary["root_rows_omitted"]) == (1, 1)
    assert (summary["remote_leaf_rows_sampled"], summary["remote_leaf_rows_omitted"]) == (1, 400)
