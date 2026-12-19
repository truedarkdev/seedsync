"""Bounded first scans through shared SSH generation ownership."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from functools import partial
from multiprocessing import get_context
from time import monotonic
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


@pytest.mark.parametrize("count", [1, 2, 4, 5, 6])
def test_startup_groups_above_the_worker_count_still_accept_priority(tmp_path, monkeypatch, count):
    scanner = MultiPathRemoteScanner(members(tmp_path, monkeypatch, count))
    expected = frozenset(str(i) for i in range(count)) if 2 <= count else frozenset()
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
@pytest.mark.parametrize("count", [2, 6])
def test_priority_during_full_startup_keeps_peers_and_explicit_successor(tmp_path, monkeypatch, published, count):
    scanner = MultiPathRemoteScanner(members(tmp_path, monkeypatch, count))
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



class ControlledTransport:
    """Picklable SSH boundary, leaving real worker launch, scanner parsing and publication in place."""

    def __init__(self, path):
        context = get_context("spawn")
        self.started = [context.Event() for _ in range(6)]
        self.release = [context.Event() for _ in range(6)]
        self.authentication = context.Value("i", 0)
        self.verification = context.Value("i", 0)
        self.digest = hashlib.md5(path.read_bytes()).hexdigest().encode()

    def authenticate(self):
        with self.authentication.get_lock():
            self.authentication.value += 1

    def detect_shell(self):
        return "/bin/sh"

    def check(self, command):
        assert "md5sum" in command
        with self.verification.get_lock():
            self.verification.value += 1
        return self.digest

    def read(self, index, command, callback, retain_output=False):
        assert f"/pair{index}" in command
        self.started[index].set()
        assert self.release[index].wait(15)
        callback(b'[{"name":"root","size":1,"is_dir":false}]')
        return b""

    def copy(self, **kwargs):
        raise AssertionError("verified script must not be copied")


def six_pair_process(tmp_path, monkeypatch):
    scanners = members(tmp_path, monkeypatch, 6)
    transport = ControlledTransport(tmp_path / "scanfs")
    for index, scanner in enumerate(scanners):
        ssh = scanner._RemoteScanner__ssh
        ssh.start_generation_control_master = transport.authenticate
        ssh.detect_shell = transport.detect_shell
        ssh.shell = transport.check
        ssh.copy = transport.copy
        ssh.shell_stream = partial(transport.read, index)
    process = ScannerProcess(MultiPathRemoteScanner(scanners), 0, verbose=False, recycle_scan_worker=True)
    return process, transport


def drain_worker(process):
    deadline = monotonic() + 8
    while process._ScannerProcess__scan_worker is not None and monotonic() < deadline:
        process.run_loop()
    assert process._ScannerProcess__scan_worker is None
    return process.pop_latest_result()


def test_six_pair_spawn_keeps_four_readers_and_serves_selection_in_next_slot(tmp_path, monkeypatch):
    process, transport = six_pair_process(tmp_path, monkeypatch)
    try:
        process.run_init()
        process.run_loop()
        assert all(signal.wait(6) for signal in transport.started[:4])
        process.prioritize_scan("5")
        assert not transport.started[5].wait(0.1)
        assert not transport.started[4].is_set()
        released = monotonic()
        transport.release[0].set()
        assert transport.started[5].wait(2)
        print(f"next free remote slot to selected pair {(monotonic() - released) * 1000:.1f} ms")
        assert not transport.started[4].is_set()
        transport.release[5].set()
        assert transport.started[4].wait(2)
        process.run_loop()
        events = process.pop_results()
        assert any(event.full_snapshot_path_pair_ids == {"5"} for event in events)
        assert process.generation == 1
        assert transport.authentication.value == transport.verification.value == 1
        for signal in transport.release:
            signal.set()
        final = drain_worker(process)
        assert final.generation == 1
        assert final.completed_path_pair_ids == {str(i) for i in range(6)}
        assert [root.path_pair_id for root in final.files] == [str(i) for i in range(6)]
    finally:
        for signal in transport.release:
            signal.set()
        process.run_cleanup()
        process.close_queues()



@pytest.mark.parametrize("covered", [False, True])
def test_six_pair_explicit_successor_after_interrupted_startup(tmp_path, monkeypatch, covered):
    process, transport = six_pair_process(tmp_path, monkeypatch)
    try:
        process.run_init()
        process.run_loop()
        assert all(signal.wait(6) for signal in transport.started[:4])
        if covered:
            transport.release[0].set()
            assert transport.started[4].wait(2)
        process.prioritize_scan("0", require_successor=True)
        process.run_loop()
        assert process._ScannerProcess__scan_worker is None
        events = process.pop_results()
        assert any(event.full_snapshot_path_pair_ids == {"0"} for event in events) is covered
        assert process.priority_state("0") == "queued"

        # Never reuse synchronization primitives a terminated child was waiting on.
        transport.release = [get_context("spawn").Event() for _ in range(6)]
        for signal in transport.release:
            signal.set()
        process.run_loop()
        successor = drain_worker(process)
        assert successor.generation == 2 and successor.completed_path_pair_ids == {"0"}
        assert successor.session_token == process.session_token
        assert not process._ScannerProcess__scan_target_queue.empty()
        process.run_loop()
        recovery = drain_worker(process)
        assert recovery.generation == 3 and recovery.completed_path_pair_ids == {str(i) for i in range(6)}
    finally:
        process.run_cleanup()
        process.close_queues()



def test_six_pair_startup_without_shared_hint_storage_uses_normal_priority_fallback(tmp_path, monkeypatch):
    process, transport = six_pair_process(tmp_path, monkeypatch)
    monkeypatch.setattr("controller.scan.scanner_process.StartupOrder", Mock(side_effect=OSError()))
    try:
        process.run_init()
        process.run_loop()
        assert all(signal.wait(6) for signal in transport.started[:4])
        process.prioritize_scan("5")
        process.run_loop()
        assert process._ScannerProcess__scan_worker is None
        assert process.priority_state("5") == "queued"
        assert process._ScannerProcess__priority_requires_full_followup
    finally:
        process.run_cleanup()
        process.close_queues()
