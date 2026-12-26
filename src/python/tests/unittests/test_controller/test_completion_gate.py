import json
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from common.breadcrumb_trace import BreadcrumbTraceCollector
from controller.completion_gate import CompletionGate, CompletionPoll
from controller.completion_trace import CompletionTrace
from controller.pending_completion import PendingCompletions
from controller.pending_completion_proof import CompletionBlocker, LocalCompletionProof
from lftp import LftpJobStatus
from model import Model, ModelFile


def _file(pair):
    file = ModelFile("root", False)
    file.path_pair_id = pair
    return file


def _gate(**changes):
    values = dict(
        poll=CompletionPoll.capture(True, ()), local=set(), remote={"one", "peer"},
        builder=Mock(), scans=lambda: (SimpleNamespace(session_token="session", generation=3), None),
        provenance=lambda key: None, receipt=lambda key: None, ownership_clear=lambda file: True,
        idle=lambda: True, trace=CompletionTrace(lambda: None), correlation=None,
    )
    return CompletionGate(**{**values, **changes})


def test_one_pass_poll_keeps_legacy_and_exact_owners_distinct():
    one, peer = _file("one"), _file("peer")
    active = SimpleNamespace(state=LftpJobStatus.State.QUEUED, file_id=one.file_id, path_pair_id="one")
    alias = SimpleNamespace(state=LftpJobStatus.State.RUNNING, file_id="root", name="root", path_pair_id=None)
    gate = _gate(local={"one", "peer"}, poll=CompletionPoll.capture(True, iter([active, alias])))
    assert gate.read(one, one.file_id)[0].blocker is CompletionBlocker.EXACT_OWNER
    assert gate.read(peer, peer.file_id)[0].blocker is CompletionBlocker.UNSCOPED_OWNER


@pytest.mark.parametrize("change", ["none", "failure", "complete", "regular", "stopped", "exact", "unscoped", "remote"])
def test_refresh_keeps_only_the_incomplete_disjoint_folder_acknowledgement(change):
    model, pending = Model(), PendingCompletions()
    file = ModelFile("root", change != "regular")
    file.path_pair_id = "one"
    file.complete_local_coverage = change == "complete"
    model.add_file(file)
    pending.add(("root", "one", None))
    pending.acknowledge_authority(file.file_id)
    active = {file.file_id if change == "exact" else ModelFile.build_file_id("peer", "one")}
    poll = CompletionPoll(False, active, {"root"} if change == "unscoped" else set())
    gate = _gate(local={"one"}, remote=set() if change == "remote" else {"one"}, poll=poll, idle=lambda: False)
    ready = Mock(return_value=True)
    assert not gate.needs_rebuild(pending, model, set(), lambda *_: change == "stopped", ready,
                                  refreshing=change != "failure")
    assert pending.authority_rebuilt(file.file_id) is (change == "none")
    ready.assert_not_called()
    assert gate.read(file, file.file_id)[0].blocker is not None
    assert _gate(local={"one"}).needs_rebuild(pending, model, set(), lambda *_: False, ready)
    ready.assert_called_once_with("one", file.file_id)


def test_share_a_verified_witness_inside_one_decision_only():
    selected = _file("one")
    receipt = {"root": object()}
    read = Mock(side_effect=[receipt, None])
    gate = _gate(receipt=read, idle=lambda: False)
    gate.builder.has_verified_pending_regular_source.return_value = True
    assert gate.read(selected, selected.file_id)[0].blocker is None
    read.assert_called_once_with(selected.file_id)
    assert gate.read(selected, selected.file_id)[0].blocker is CompletionBlocker.LOCAL
    assert read.call_count == 2


@pytest.mark.parametrize("enabled", [False, True])
def test_root_trace_failure_cannot_reverse_an_allowed_proof(enabled):
    file = _file("one")
    proof = LocalCompletionProof(True, "accepted")
    target = (file.file_id, "unused") if enabled else None
    with patch("controller.completion_gate.read_local_completion_root", return_value=proof), \
            patch("controller.completion_gate.private_observation.terminal_target", return_value=target), \
            patch("controller.completion_gate.private_observation.emit_terminal", side_effect=OSError) as emit:
        assert _gate().read(file, file.file_id)[0].blocker is None
    assert emit.call_count == int(enabled)


def test_scoped_rebuild_consumes_all_ready_signals_and_rearms_after_stop():
    model = Model()
    pending = PendingCompletions()
    selected, peer = _file("one"), _file("peer")
    for file in selected, peer:
        model.add_file(file)
        pending.add((file.name, file.path_pair_id, None))
        pending.acknowledge_authority(file.file_id)
    gate = _gate(local={"one", "peer"})
    ready = Mock(side_effect=lambda pair, key: pair == "one")
    stopped = Mock(return_value=False)
    assert not gate.needs_rebuild(pending, model, {"one"}, stopped, ready)
    assert ready.call_count == 2
    assert gate.needs_rebuild(pending, model, {"peer"}, stopped, ready)
    stopped.return_value = True
    assert not gate.needs_rebuild(pending, model, set(), stopped, None)
    stopped.return_value = False
    assert gate.needs_rebuild(pending, model, set(), stopped, None)


@pytest.mark.parametrize("change", ["none", "incomplete_only", "exact", "unscoped", "complete", "stopped",
                                    "no_peer", "regular", "missing_remote", "new_retirement"])
def test_failed_poll_only_preserves_the_known_missing_source_of_an_incomplete_peer(change):
    model, pending = Model(), PendingCompletions()
    file = ModelFile("root", change != "regular")
    file.path_pair_id = "one"
    file.complete_local_coverage = change == "complete"
    model.add_file(file)
    key = file.file_id
    pending.add((file.name, "one", None))
    pending.acknowledge_authority(key)
    if change != "incomplete_only":
        pending.await_source(key)
    if change == "new_retirement":
        pending.register_retirements({("root", "one", None): key})
    active = {key if change == "exact" else ModelFile.build_file_id("peer", "one")}
    poll = CompletionPoll(False, set() if change == "no_peer" else active,
                          {"root"} if change == "unscoped" else set())
    gate = _gate(local={"one"}, remote=set() if change == "missing_remote" else {"one"},
                 poll=poll, idle=lambda: False)
    ready = Mock(return_value=True)
    assert not gate.needs_rebuild(pending, model, set(), lambda *_: change == "stopped", ready)
    ready.assert_not_called()
    assert gate.read(file, key)[0].blocker is not None
    assert pending.awaiting_source(key) is (change == "none")
    healthy = _gate(local={"one"})
    assert healthy.needs_rebuild(pending, model, set(), lambda *_: False, None) is (change != "none")
    assert healthy.needs_rebuild(pending, model, set(), lambda *_: False, ready)
    ready.assert_called_once_with("one", key)


@pytest.mark.parametrize("mode", ["disabled", "failing", "durable"])
def test_missing_source_wait_does_not_depend_on_diagnostics(tmp_path, mode):
    model, pending = Model(), PendingCompletions()
    file = ModelFile("incomplete-private-folder", True)
    file.path_pair_id = "one"
    file.complete_local_coverage = False
    model.add_file(file)
    pending.add((file.name, "one", None))
    pending.acknowledge_authority(file.file_id)
    pending.await_source(file.file_id)
    sink = BreadcrumbTraceCollector(lambda: mode != "disabled", max_entries=8,
                                    durable_enabled=mode == "durable", durable_path=str(tmp_path))
    try:
        if mode == "failing":
            sink.record = Mock(side_effect=RuntimeError("busy"))
        gate = _gate(local={"one"}, poll=CompletionPoll(False, {"peer"}, set()),
                     trace=CompletionTrace(lambda: sink), idle=lambda: False)
        assert not gate.needs_rebuild(pending, model, set(), lambda *_: False, None)
        assert pending.awaiting_source(file.file_id)
        assert gate.read(file, file.file_id)[0].blocker is CompletionBlocker.POLL
        if mode == "failing":
            sink.record.assert_called_once()
    finally:
        sink.close()
    if mode == "durable":
        rows = [json.loads(row) for row in (tmp_path / "breadcrumbs.jsonl").read_bytes().splitlines()]
        record, = (r for r in rows if r.get("message") == "pending_completion_authority_wake")
        assert record["details"]["retained_check"] is True
        assert record["details"]["decision"] == "blocked"
        assert file.name not in json.dumps(record)
