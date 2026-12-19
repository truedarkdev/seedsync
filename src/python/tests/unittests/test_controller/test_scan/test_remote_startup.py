"""Bounded first scans through shared SSH generation ownership."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import hashlib
from threading import Event
from unittest.mock import Mock

import pytest

from controller.scan import MultiPathRemoteScanner, RemoteScanLease, RemoteScanner, ScannerError, ScannerProcess
from controller.scan.contract import ScannerResult
from ssh import SshcpError


def members(tmp_path, monkeypatch, count=2, *, different=None):
    monkeypatch.setattr("controller.scan.remote_scanner.tempfile.gettempdir", lambda: str(tmp_path))
    lease = RemoteScanLease.create()
    script = tmp_path / "scanfs"
    script.write_bytes(b"#!/bin/sh\\n")
    scanners = []
    for index in range(count):
        options = dict(remote_address="host", remote_username="user", remote_password="test", remote_port=22,
                       remote_path_to_scan=f"/pair{index}", local_path_to_scan_script=str(script),
                       remote_path_to_scan_script="/tools/scanfs", path_pair_id=str(index),
                       remote_scan_lease=lease, remote_python_path="python3")
        if index == 1 and different:
            options.update(different)
        scanners.append(RemoteScanner(**options))
    return scanners


@pytest.mark.parametrize("count", [1, 2, 4, 5])
def test_startup_pool_only_absorbs_priority_when_all_pairs_fit(tmp_path, monkeypatch, count):
    scanner = MultiPathRemoteScanner(members(tmp_path, monkeypatch, count))
    expected = frozenset(str(i) for i in range(count)) if 2 <= count <= 4 else frozenset()
    assert scanner.startup_parallel_pairs() == expected


@pytest.mark.parametrize("different", [
    {"remote_address": "other"}, {"remote_username": "other"}, {"remote_password": "different"},
    {"remote_port": 2222}, {"remote_python_path": "other"}, {"remote_path_to_scan_script": "/other/scanfs"},
    {"local_path_to_scan_script": "/other/scanfs"}, {"remote_scan_lease": None}, {"path_pair_id": "0"},
])
def test_incompatible_scanners_cannot_absorb_an_initial_priority(tmp_path, monkeypatch, different):
    scanner = MultiPathRemoteScanner(members(tmp_path, monkeypatch, different=different))
    assert not scanner.startup_parallel_pairs()


@pytest.mark.parametrize("published", [False, True])
def test_priority_during_full_startup_keeps_peers_and_explicit_successor(tmp_path, monkeypatch, published):
    scanner = MultiPathRemoteScanner(members(tmp_path, monkeypatch))
    process = ScannerProcess(scanner, 0, verbose=False, recycle_scan_worker=True)
    worker = Mock()
    worker.is_alive.side_effect = [True, True, True, False, False]
    process._ScannerProcess__scan_worker = worker
    process._ScannerProcess__scan_generation = 1
    process._ScannerProcess__scan_worker_started_at = datetime.now()
    process._ScannerProcess__scan_worker_control_connection = Mock()
    process._ScannerProcess__scan_worker_control_connection.poll.return_value = False
    if published:
        process._ScannerProcess__publish_result(ScannerResult(
            datetime.now(), [], scanned_path_pair_ids={"0"}, completed_path_pair_ids={"0"},
            generation=1, session_token=process.session_token, is_full_snapshot=True,
            full_snapshot_path_pair_ids={"0"},
        ))
    try:
        process.prioritize_scan("0")
        process.run_loop()
        worker.terminate.assert_not_called()
        assert process._ScannerProcess__scan_target_queue.empty()
        process.prioritize_scan("0", require_successor=True)
        process.run_loop()
        worker.terminate.assert_called_once()
        assert process._ScannerProcess__scan_target_queue.take() == ({"0"}, True)
        assert process._ScannerProcess__priority_requires_full_followup
        assert bool(process.pop_results()) is published
    finally:
        process.close_queues()


@pytest.mark.parametrize("failure", [False, True])
def test_shared_startup_probes_once_and_serves_peer_during_held_root(tmp_path, monkeypatch, failure):
    scanners = members(tmp_path, monkeypatch)
    first, peer = scanners
    held, released, ready = Event(), Event(), Event()
    digest = hashlib.md5((tmp_path / "scanfs").read_bytes()).hexdigest().encode()
    checks = []

    def shell(index, command):
        if "md5sum" in command:
            checks.append(index)
            return digest
        if index == 0:
            held.set()
            assert released.wait(5)
            if failure:
                raise SshcpError("Connection refused by server")
        else:
            ready.set()
        return b'[{"name":"root","size":1,"is_dir":false}]'

    for index, scanner in enumerate(scanners):
        ssh = scanner._RemoteScanner__ssh
        monkeypatch.setattr(ssh, "start_generation_control_master", Mock())
        monkeypatch.setattr(ssh, "detect_shell", Mock(return_value="/bin/sh"))
        monkeypatch.setattr(ssh, "shell", lambda command, i=index: shell(i, command))
    aggregate = MultiPathRemoteScanner(scanners)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(aggregate.scan)
        try:
            assert held.wait(3)
            assert ready.wait(3)
            assert len(checks) == 1
        finally:
            released.set()
        if failure:
            with pytest.raises(ScannerError) as err:
                future.result(5)
            assert err.value.recoverable and aggregate.failed_path_pair_ids() == {"0"}
            assert [root.path_pair_id for root in err.value.files] == ["1"]
        else:
            assert [root.path_pair_id for root in future.result(5)] == ["0", "1"]
    assert first.export_recycled_state()[0] is failure
    assert peer.export_recycled_state()[0] is False
    assert all(scanner._RemoteScanner__ssh.detect_shell.called for scanner in scanners)
    assert sum(scanner._RemoteScanner__ssh.start_generation_control_master.call_count for scanner in scanners) == 1



@pytest.mark.parametrize("reason,recoverable", [("Timed out", True), ("Incorrect password", False)])
def test_shared_authentication_failure_never_prompts_a_second_time(tmp_path, monkeypatch, reason, recoverable):
    scanners = members(tmp_path, monkeypatch)
    start = Mock(side_effect=SshcpError(reason))
    for scanner in scanners:
        monkeypatch.setattr(scanner._RemoteScanner__ssh, "start_generation_control_master", start)
        monkeypatch.setattr(scanner._RemoteScanner__ssh, "detect_shell", Mock(side_effect=AssertionError))
    aggregate = MultiPathRemoteScanner(scanners)
    with pytest.raises(ScannerError) as err:
        aggregate.scan()
    assert err.value.recoverable is recoverable
    start.assert_called_once_with()
    if recoverable:
        assert aggregate.failed_path_pair_ids() == {"0", "1"}
    assert all(scanner.export_recycled_state()[0] is True for scanner in scanners)
