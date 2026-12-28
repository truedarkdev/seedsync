"""An unrelated Queue can land while a PGET owns only its initial checkpoint."""

from dataclasses import replace
from datetime import datetime, timedelta
from unittest.mock import patch

import pytest

from controller import Controller
from controller.checkpoint_ownership import CheckpointOwnership, CheckpointScope
from controller.placement_paths import PlacementPaths
from controller.scan import ScannerResult
from controller.scan.multi_path_active_scanner import MultiPathActiveScanner
from lftp import LftpJobStatus
from model import Model, ModelFile
from tests.unittests.test_controller import test_independent_download_updates as fixture


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("scan_before_queue", [True, False])
def test_peer_queue_keeps_an_admitted_pget_until_checkpoint_repair(tmp_path, pair, scan_before_queue):
    def temporary_scanner(paths, **kwargs):
        return MultiPathActiveScanner(paths, use_temp_file=True)

    with patch.object(fixture, "MultiPathActiveScanner", temporary_scanner), fixture._downloads(tmp_path) as owner:
        name = "active.bin"
        key = ModelFile.build_file_id(name, "one")
        peer = ModelFile.build_file_id("peer", pair)
        (tmp_path / "one" / "remote" / name).write_bytes(b"x" * 100)
        owner._Controller__remote_scan_process.run_loop()
        owner.runtime_turn.run()
        engine = owner._Controller__lftp
        updater = owner._Controller__updater
        scan = owner._Controller__active_scan_process
        stage = tmp_path / "one" / "stage" / (name + ".lftp")
        sidecar = stage.with_name(stage.name + ".lftp-pget-status")

        def queue(target):
            answer = fixture._submit(owner, Controller.Command.Action.QUEUE, target)
            fixture._drive(owner, lambda: answer)
            assert answer == ["ok"]

        def read():
            return owner.get_model_root_updates("one", [key])["records"][0]

        def poll(done=None):
            row = LftpJobStatus(7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, name, "")
            row.path_pair_id = row.path_pair_name = "one"
            if done is not None:
                row.total_transfer_state = LftpJobStatus.TransferState(done, 100, done, 1, 1)
            engine.status.return_value = [row]
            owner._lftp_status.next_poll_at = datetime.min
            owner.runtime_turn.run()
            return read()

        queue(key)
        assert poll()["state"] == "downloading"
        assert key in updater._checkpoint_ownership._committed
        sidecar.write_bytes(b"size=-2\n0.pos=0\n")
        if scan_before_queue:
            scan.run_loop()
            assert poll()["state"] == "downloading"
            assert key in updater._checkpoint_ownership.rechecks
        with patch.object(owner, "_get_lftp_status_snapshot", return_value=None):
            queue(peer)
            if not scan_before_queue:
                scan.run_loop()
                owner.runtime_turn.run()
            cached = read()
            assert cached["state"] == "downloading"
            assert key in updater._checkpoint_ownership.rechecks
        # A second disjoint lifecycle can turn over before a usable checkpoint.
        queue(ModelFile.build_file_id("peer", "two" if pair == "one" else "one"))
        row = poll(95)
        assert key in owner._Controller__malformed_status_only_file_ids
        assert row["state"] == "downloading"
        assert "queue" not in row["view"]["actions"]
        assert row["transferred_size"] is None
        stage.write_bytes(b"x" * 40)
        sidecar.write_bytes(b"size=100\n0.pos=40\n")
        scan.run_loop()
        row = poll(45)
        assert key not in owner._Controller__malformed_status_only_file_ids
        assert row["state"] == "downloading"
        assert row["transferred_size"] == 45
        assert poll(65)["transferred_size"] == 65


@pytest.mark.parametrize("change", [
    "disjoint", "overlap", "same", "unknown", "job", "duplicate", "expired", "retry",
    "lifecycle", "session", "publication", "stopped", "unaccepted", "unpublished",
])
def test_queue_recheck_requires_an_exact_unexpired_peer(change):
    owner = CheckpointOwnership()
    now = datetime.now()
    scope = CheckpointScope("session", 1, 2, {"job": 5}, now + timedelta(seconds=3), False,
                            now, {("job", None, None)}, {"job"}, lambda *_: False)
    roots = PlacementPaths({}, {}, "/stage", "/final", "/remote", None, None)
    model = Model()
    file = ModelFile("job", False)
    file.state = ModelFile.State.DOWNLOADING
    if change != "unpublished":
        model.add_file(file)
    row = LftpJobStatus(3, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "job", "")
    marker = ScannerResult(now, [], malformed_status_only_file_ids=["job"], generation=1,
                           session_token="session", scan_started_at=now)
    assert "job" in owner.reconcile(scope, [row], {"job": [row]}, set(), marker, "fresh_healthy", True)
    witness = owner.rechecks["job"].owner
    target = ModelFile("job" if change == "same" else "other", False)
    scope = replace(scope, epoch=3)
    if change == "overlap":
        target = ModelFile("job/leaf", False)
    if change == "unknown":
        target.path_pair_id = "missing"
    if change == "job":
        row = LftpJobStatus(4, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "job", "")
    if change == "expired":
        scope = replace(scope, now=scope.expiry)
    if change == "retry":
        scope = replace(scope, retry=True)
    if change == "lifecycle":
        scope = replace(scope, lifecycles={"job": 6})
    if change == "session":
        scope = replace(scope, session="replacement")
    if change == "publication":
        scope = replace(scope, epoch=4)
    if change == "stopped":
        scope = replace(scope, stopped=lambda *_: True)
    if change == "unaccepted":
        scope = replace(scope, active=())
    owner.carry_queue_peers(target, model, roots, scope, [row, row] if change == "duplicate" else [row], 2)
    expected = replace(witness, publication_epoch=3) if change == "disjoint" else witness
    assert owner.rechecks["job"].owner == expected


def test_repeated_disjoint_queues_during_slow_start_keep_only_live_evidence():
    owner = CheckpointOwnership()
    now = datetime.now()
    scope = CheckpointScope("session", 1, 2, {"job": 5}, now + timedelta(seconds=3), False,
                            now, {("job", None, None)}, {"job"}, lambda *_: False)
    roots = PlacementPaths({}, {}, "/stage", "/final", "/remote", None, None)
    file = ModelFile("job", False)
    file.state = ModelFile.State.DOWNLOADING
    model = Model()
    model.add_file(file)
    row = LftpJobStatus(3, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "job", "")
    marker = ScannerResult(now, [], malformed_status_only_file_ids=["job"], generation=1,
                           session_token="session", scan_started_at=now)
    assert owner.reconcile(scope, [row], {"job": [row]}, set(), marker, "fresh_healthy", True)
    for index in range(1, 8):
        then = now + timedelta(seconds=2 * index)
        scope = replace(scope, now=then, epoch=scope.epoch + 1)
        owner.carry_queue_peers(ModelFile(f"peer-{index}", False), model, roots, scope, [row], scope.epoch - 1)
        assert owner.rechecks["job"].owner.expiry == scope.expiry
        assert owner.reconcile(scope, [row], {"job": [row]}, {"job"}, None, "cached_inflight", False)
        scope = replace(scope, expiry=then + timedelta(seconds=3))
        assert owner.reconcile(scope, [row], {"job": [row]}, {"job"}, None, "fresh_healthy", True)
