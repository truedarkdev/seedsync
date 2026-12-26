"""Direct contracts for optional Local scan observations."""

import json
import logging
from unittest.mock import Mock

import pytest

from common.breadcrumb_trace import opaque_trace_correlation
from controller.local_scan_sources import LocalRootProof
from controller.local_source_trace import record_adoption
from controller.model_render_trace import ModelRenderTrace
from system import SystemFile


def _trace(*outcomes):
    trace = ModelRenderTrace(logging.getLogger(__name__))
    emitter = Mock()
    emitter.is_effectively_enabled.return_value = True
    emitter.record.side_effect = outcomes
    trace.set_emitter(emitter)
    return trace, emitter


def test_selected_root_evidence_is_shallow_private_and_retried_until_retained():
    trace, emitter = _trace("enqueued", RuntimeError("sink unavailable"), "retained")
    pair, key = "test-pair-name", "example-folder"
    previous, adopted = SystemFile(key, 3, True), SystemFile(key, 3, True)
    adopted.add_child(SystemFile("nested-file", 3))
    before = {pair: {key: previous, "extra": SystemFile("extra", 5)}}
    after = {pair: {key: adopted}}
    proof = LocalRootProof("test-scan-session", 1, adopted)
    for _ in range(4):
        record_adoption(trace, "local_files_set", before, after, after, proof=lambda _: proof, selected=key)

    assert emitter.record.call_count == 3
    first, second, third = emitter.record.call_args_list
    assert first == second == third
    source, message, details = first.args
    assert (source, message) == ("model_builder", "local_source_adoption")
    assert details["schema"] == "model_builder.local_source_adoption.v1"
    assert details["source_generation_known"] is True
    assert details["current_root_count"] == 2 and details["current_file_root_count"] == 1
    assert details["incoming_root_count"] == 1 and details["committed_directory_root_count"] == 1
    assert details["selected_incoming_same_committed"] is True
    assert details["selected_current_same_committed"] is False
    assert details["selected_current_size"] == details["selected_committed_size"] == 3
    assert details["selected_root_ref"] == opaque_trace_correlation(key)
    assert first.kwargs["corr_id"] == details["path_pair_correlation"] == opaque_trace_correlation(pair)
    serialized = json.dumps([first.args, first.kwargs])
    for raw in (key, pair, "test-scan-session", "nested-file"):
        assert raw not in serialized


@pytest.mark.parametrize("generation", [1, -1, True])
def test_proof_evidence_requires_the_exact_committed_source_and_valid_generation(generation):
    trace, emitter = _trace("retained")
    root = SystemFile("root", 1, True)
    old = SystemFile("root", 1, True)
    committed = {None: {"root": root}}
    for source in (old, root):
        proof = LocalRootProof("session", generation, source)
        record_adoption(trace, "root_scan_proof_adoption", {}, {}, committed, proof=lambda _: proof, selected=None)
        if source is old or type(generation) is not int or generation < 0:
            emitter.record.assert_not_called()
        else:
            emitter.record.assert_called_once()
            assert emitter.record.call_args.args[2]["path_pair_known"] is False
