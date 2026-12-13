from dataclasses import replace
from datetime import datetime, timedelta
from time import monotonic
from unittest.mock import Mock, patch

import pytest

from controller.child_resume import ChildQueueSource, ChildResumeControls, ChildResumeEvidence, ChildResumeOwner
from controller.placement_commands import PlacementCommand, PlacementCommandScope
from controller.queue_dispatch_registry import PendingQueueDispatch, QueueDispatchRegistry
from lftp import LftpJobStatus
from model import ModelFile


def accept_child(owner, registry, root, child, pair, *, floor=("local", 2), remote=("remote", 1),
                 source=(49, 90), retire_pending=True):
    scope = PlacementCommandScope(root, child, pair)
    file_id = ModelFile.build_file_id(child, pair)
    sequence = registry.next_sequence(file_id)
    dispatch = PendingQueueDispatch(monotonic(), child, pair, operation_sequence=sequence,
                                    child_source=ChildQueueSource(scope, source, 0, 0))
    registry.admit(file_id, dispatch)
    controls = ChildResumeControls(sequence, 0, 0, True, False, True)
    owner.accept(file_id, scope, dispatch, registry, controls, floor, remote, lambda: None)
    assert owner.get(file_id) is not None
    if retire_pending:
        assert registry.retire(file_id, dispatch)
    return file_id, owner.get(file_id)


def child_job(roots, child, pair, *, job=3, state=LftpJobStatus.State.RUNNING, kind=LftpJobStatus.Type.PGET):
    remote, stage = roots[pair]
    row = LftpJobStatus(job, kind, state, child, "", f"{remote}/{child}", f"{stage}/{child}")
    row.path_pair_id = pair
    return row


def observe(owner, registry, statuses, roots, *, healthy=True, complete=True):
    rows = tuple((row.file_id, row.path_pair_id, row.remote_path, row.local_path, row.type, row.state, row.job_correlation)
                 for row in statuses)
    census = (rows, healthy, complete, 1, None)
    owner.observe_census(statuses, census, lambda: roots, registry.sequence)
    return census


@pytest.mark.parametrize("invalid", ["ambiguous", "unhealthy", "incomplete", "wrong_pair", "mirror", "new_job", "sequence"])
def test_child_retirement_requires_same_running_job_and_trustworthy_absence(invalid):
    owner, registry = ChildResumeOwner(), QueueDispatchRegistry()
    child, pair = "root/leaf", "pair-a"
    roots = {pair: ("/remote", "/stage")}
    file_id, resume = accept_child(owner, registry, "root", child, pair)
    observe(owner, registry, [child_job(roots, child, pair, state=LftpJobStatus.State.QUEUED)], roots)
    observe(owner, registry, [], roots)
    assert resume.phase == "admitted" and resume.retired_at is None
    running = child_job(roots, child, pair)
    observe(owner, registry, [running], roots)
    assert resume.phase == "running"
    rows = {
        "ambiguous": [running, running], "mirror": [child_job(roots, "root", pair, kind=LftpJobStatus.Type.MIRROR)],
        "new_job": [child_job(roots, child, pair, job=4)],
    }.get(invalid, [])
    if invalid == "wrong_pair":
        running.path_pair_id = "other"
        rows = [running]
    if invalid == "sequence":
        registry.next_sequence(file_id)
    observe(owner, registry, rows, roots, healthy=invalid != "unhealthy", complete=invalid != "incomplete")
    assert owner.get(file_id) is None


@pytest.mark.parametrize("root_mode", [False, True])
def test_bound_receipt_reads_origin_once_and_requires_exact_authority(root_mode):
    owner, registry = ChildResumeOwner(), QueueDispatchRegistry()
    child, pair = "root/leaf", "pair-a"
    roots = {pair: ("/remote", "/stage")}
    file_id, resume = accept_child(owner, registry, "root", child, pair)
    observe(owner, registry, [child_job(roots, child, pair)], roots)
    statuses = []
    census = observe(owner, registry, statuses, roots)
    assert owner.retired(file_id, resume.scope)
    now = datetime.now()
    controls = ChildResumeControls(registry.sequence(file_id), 0, 0, True, False, False)
    evidence = ChildResumeEvidence(controls, statuses, census, now + timedelta(seconds=30), 1,
                                   True, not root_mode, True, ("local", 3), ("remote", 1), ("local", 3))
    calls = []
    source = object()

    def read_scan(token, adaptive):
        calls.append((token, adaptive))
        return source, now

    trace = Mock(spec=["record"], record=Mock(side_effect=RuntimeError("fixture trace failure")))
    grant = owner.authorize(file_id, resume.scope, lambda: evidence, read_scan, lambda: resume.source_identity, lambda: True,
                            lambda: trace)
    assert grant is not None and calls == [(("local", 3), root_mode)]
    trace.record.assert_called_once()
    assert trace.record.call_args.args[2] == {
        "schema": "child_resume_authority.v1", "receipt_phase": "retired", "decision": "accepted",
    }
    receipt = grant.receipt
    assert grant.is_current()
    assert calls == [(("local", 3), root_mode)] * 2
    for changed in (replace(evidence, census=tuple(list(census))), replace(evidence, statuses=[]),
                    replace(evidence, controls=replace(controls, sequence=controls.sequence + 1)),
                    replace(evidence, controls=replace(controls, child_stopped=True)),
                    replace(evidence, controls=replace(controls, parent_epoch=1)),
                    replace(evidence, remote_token=("other", 1)), replace(evidence, scanner=("local", 4)),
                    replace(evidence, status_expiry=now - timedelta(seconds=1))):
        assert not owner.current(file_id, receipt, changed, read_scan)
    assert len(calls) == 2
    assert not owner.current(file_id, receipt, evidence, lambda *_: (object(), now))
    assert owner.authorize(file_id, resume.scope, lambda: evidence, lambda *_: (source, resume.retired_at),
                           lambda: resume.source_identity, lambda: True) is None
    owner.consume(file_id, resume)
    assert not owner.current(file_id, receipt, evidence, read_scan)


def test_control_revokes_ingress_and_resolved_children_in_one_receipt_walk():
    class CountingRegistry(QueueDispatchRegistry):
        walks = 0

        def values(self):
            self.walks += 1
            return super().values()

    owner, registry = ChildResumeOwner(), CountingRegistry()
    lexical, alias_resume = accept_child(owner, registry, "alias", "alias/child", "pair-a")
    resolved, resolved_resume = accept_child(owner, registry, "canonical", "canonical/child", "pair-a", retire_pending=False)
    peer, peer_resume = accept_child(owner, registry, "canonical", "canonical/child", "pair-b", retire_pending=False)
    alias = ModelFile.build_file_id("alias", "pair-a")
    with patch.object(PlacementCommand, "capture", wraps=PlacementCommand.capture) as capture:
        owner.revoke(registry, ("STOP", alias, alias), ("canonical", "pair-a"))
    assert list(owner) == [peer]
    assert owner.get(peer) is peer_resume and owner.get(lexical) is None
    assert alias_resume.dispatch.child_source is None and resolved_resume.dispatch.child_source is None
    assert set(registry) == {resolved, peer} and peer_resume.dispatch.child_source.scope.root == "canonical"
    capture.assert_called_once()
    assert registry.walks == 1


def test_child_request_binds_one_stopped_parent_and_source():
    file = ModelFile("folder/child", False)
    file.path_pair_id = "pair"
    epochs = {ModelFile.build_file_id("folder", "pair"): 2}

    def capture(origin="manual", source=(1, 2), stopped=True):
        return ChildQueueSource.capture(file, origin, source, lambda root, pair: stopped, epochs, 8)

    bound = capture()
    epochs.clear()
    assert bound == ChildQueueSource(PlacementCommandScope("folder", "folder/child", "pair"), (1, 2), 2, 8)
    assert capture(origin="startup_recovery") is None
    assert capture(source=None) is None
    assert capture(stopped=False) is None
