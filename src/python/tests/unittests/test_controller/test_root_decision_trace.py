import copy
import json

from common.breadcrumb_trace import opaque_trace_correlation
from controller import ModelBuilder
from controller.file_state_policy import RootCompletion, RootCompletionProjection
from controller.local_library_inventory import LocalLibraryInventory
from controller.root_decision_trace import RootDecisionTrace, TraceSignatureHistory, TRACE_SIGNATURE_LIMIT
from controller.root_render_evidence import RootCoverageObservation
from controller.root_render_plan import RootRenderInput
from model import ModelFile
from system import SystemFile


class _Sink:
    def __init__(self, *, live=True, mutate=False, categories=frozenset({"model.mixed_root", "queue.exclusion"})):
        self.live = live
        self.mutate = mutate
        self.categories = categories
        self.calls = []
        self.result = "retained"

    def is_effectively_enabled(self, category, level="info"):
        return self.live and category in self.categories

    def record(self, component, message, details, **envelope):
        self.calls.append((component, message, copy.deepcopy(details), envelope))
        if self.mutate and message == "mixed_root_decision":
            details["counts"]["partial"] = -100
            details["type_relation"].clear()
            details["presence"].clear()
        return self.result


class _NoDiagnosticWalk(SystemFile):
    def iter_children(self):
        raise AssertionError("diagnostics traversed a scan tree")


def _scope(sink, history):
    inventory = LocalLibraryInventory()
    inventory.observe({"private-pair"}, set(), set(), False, set(), None)
    trace = RootDecisionTrace.begin(sink, history, inventory, 27)
    assert trace is not None
    return trace


def _observation(trace, *, covered=False, stopped=False):
    remote = _NoDiagnosticWalk("private-root", 10)
    local = _NoDiagnosticWalk("private-root", 10 if covered else 2, is_staging=True)
    remote.path_pair_id = local.path_pair_id = "private-pair"
    identity = ModelFile.build_file_id(remote.name, remote.path_pair_id)
    observation = trace.observe(
        RootRenderInput(identity, remote, local, None), RootCoverageObservation(remote, local),
        presentation_coverage=covered, explicitly_stopped=stopped,
    )
    assert observation is not None
    return identity, observation


def test_both_channels_share_root_facts_and_isolate_their_payloads_from_the_sink():
    sink = _Sink(mutate=True)
    history = TraceSignatureHistory()
    identity, observed = _observation(_scope(sink, history))
    projection = RootCompletionProjection(ModelFile.State.DEFAULT, RootCompletion.NONE, None, False)
    observed.coverage(sink)
    observed.promotion(sink, projection, ModelFile.State.DEFAULT)
    observed.default(sink, ModelFile.State.MOVE_FAILED, lifecycle_marker=True,
                     move_failed_marker=True, transfer_hint=False)
    coverage, promotion, ordinary = sink.calls
    assert [entry[1] for entry in sink.calls] == [
        "mixed_root_decision", "mixed_root_decision", "root_default_decision",
    ]
    assert coverage[2]["counts"] == promotion[2]["counts"] == {
        "matched": 0, "missing": 0, "partial": 1, "extra_staging": 0, "collision": 0,
    }
    assert coverage[2]["type_relation"] == promotion[2]["type_relation"]
    assert coverage[2]["freshness"] == {
        "scan": "staging", "inventory": "scanning", "scope": "path_pair",
    }
    assert coverage[2]["versions"] == {"model": "unknown", "inventory": 1, "cycle": 27}
    assert [item[2]["reason"] for item in sink.calls] == ["partial", "partial", "move_failed"]
    assert ordinary[3]["trace_scope"] == "flow"
    assert "_coalesce_key" not in ordinary[3]
    assert all(item[3]["corr_id"] == opaque_trace_correlation(identity) for item in sink.calls)
    assert identity not in json.dumps(sink.calls)
    assert "private-root" not in json.dumps(sink.calls)
    assert "private-pair" not in json.dumps(sink.calls)


def test_trace_history_preserves_quiet_acceptance_retry_and_default_repetition():
    sink = _Sink()
    history = TraceSignatureHistory()
    trace = _scope(sink, history)
    _, accepted = _observation(trace, covered=True)
    accepted.coverage(sink)
    assert sink.calls == []
    _, rejected = _observation(trace)
    sink.result = "enqueued"
    rejected.coverage(sink)
    assert next(iter(history.values())).startswith("enqueued:")
    sink.result = "retained"
    rejected.coverage(sink)
    assert next(iter(history.values())).startswith("retained:")
    assert sink.calls[0][3]["_coalesce_key"] == sink.calls[1][3]["_coalesce_key"]
    accepted.coverage(sink)
    accepted.coverage(sink)
    assert len(sink.calls) == 3
    assert sink.calls[-1][2]["outcome"] == "accepted"
    for _ in range(2):
        rejected.default(sink, ModelFile.State.DEFAULT, lifecycle_marker=False,
                         move_failed_marker=False, transfer_hint=False)
    assert sink.calls[-1] == sink.calls[-2]
    for index in range(TRACE_SIGNATURE_LIMIT + 10):
        history.remember((str(index), "peer"), "signature", True)
    assert len(history) == TRACE_SIGNATURE_LIMIT
    assert ("0", "peer") not in history


def test_disabled_and_failed_gate_decline_the_diagnostic_owner():
    class FailingGate(_Sink):
        def is_effectively_enabled(self, category, level="info"):
            raise RuntimeError("gate unavailable")

    for sink in (_Sink(live=False), FailingGate(), None):
        assert RootDecisionTrace.begin(sink, TraceSignatureHistory(), LocalLibraryInventory(), None) is None


def _root(pair, local_size):
    root = SystemFile("bundle", local_size, is_dir=True)
    root.path_pair_id = pair
    root.add_child(SystemFile("leaf", local_size, mtime_ns=1_000_000_000))
    return root


def test_partial_pair_trace_retains_the_selected_history_and_leaves_the_peer_quiet():
    selected, peer = ("selected", "peer")
    builder = ModelBuilder()
    # A default-category activation resets the shared signature history.
    # Run mixed-only to exercise the history copied into the partial Builder.
    sink = _Sink(categories={"model.mixed_root"})
    builder.set_remote_files([_root(selected, 10), _root(peer, 10)])
    builder.set_local_files([_root(selected, 3), _root(peer, 2)])
    builder.set_stop_resume_trace_breadcrumb(sink)
    live = builder.build_model()
    selected_id = ModelFile.build_file_id("bundle", selected)
    peer_id = ModelFile.build_file_id("bundle", peer)
    assert live.get_file(selected_id).state == live.get_file(peer_id).state == ModelFile.State.DEFAULT
    assert {item[3]["corr_id"] for item in sink.calls} == {
        opaque_trace_correlation(selected_id), opaque_trace_correlation(peer_id),
    }
    sink.calls.clear()
    partial = builder.build_authoritative_pair_roots(selected, [_root(selected, 10)], [_root(selected, 10)], set())
    assert partial is not None
    assert partial.model.get_file(selected_id).state == ModelFile.State.DOWNLOADED
    assert [(item[2]["decision_kind"], item[2]["outcome"]) for item in sink.calls] == [
        ("coverage", "accepted"), ("promotion", "accepted"),
    ]
    assert {item[3]["corr_id"] for item in sink.calls} == {opaque_trace_correlation(selected_id)}
    assert builder.build_model() is live


def test_normal_render_switches_to_the_current_sink_after_selected_callback():
    builder = ModelBuilder()
    old = _Sink()
    current = _Sink()
    builder.set_remote_files([_root("selected", 10)])
    builder.set_local_files([_root("selected", 3)])
    builder.set_stop_resume_trace_breadcrumb(old)
    selected = ModelFile.build_file_id("bundle", "selected")
    row = builder.build_model(
        private_selected_root_id=selected,
        private_selected_callback=lambda *args: builder.set_stop_resume_trace_breadcrumb(current),
    ).get_file(selected)
    assert row.state == ModelFile.State.DEFAULT
    assert old.calls == []
    assert [item[1] for item in current.calls] == [
        "mixed_root_decision", "mixed_root_decision", "root_default_decision",
    ]
