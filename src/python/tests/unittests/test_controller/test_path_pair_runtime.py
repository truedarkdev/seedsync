import logging
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock, call, patch

import pytest

from common import PathPair
from controller import path_pair_runtime


@pytest.fixture
def runtime_inputs(tmp_path):
    final = str(tmp_path / "final")
    pair = PathPair("/remote/selected", final, "Selected", "selected")
    paths = path_pair_runtime.PathPairRuntimePaths.resolve([pair], (None, None), None, None)
    config = SimpleNamespace(
        lftp=SimpleNamespace(use_temp_file=False, remote_address="host", remote_username="user", remote_port=22,
                             remote_path_to_scan_script="/scanfs"),
        controller=SimpleNamespace(managed_extract_folders_enabled=False, interval_ms_downloading_scan=10,
                                   interval_ms_local_scan=20, interval_ms_remote_scan=30),
    )
    context = SimpleNamespace(config=config, args=SimpleNamespace(local_path_to_scanfs="/scanfs"),
                              breadcrumb_trace=Mock())
    return paths, context


@pytest.mark.parametrize("phase,failed", [("allocate", 0), ("allocate", 1), ("allocate", 2),
                                          ("start", 0), ("start", 1), ("start", 2), ("force_scan", 2)])
def test_failed_runtime_retires_each_constructed_process_once(runtime_inputs, phase, failed):
    paths, context = runtime_inputs
    roles = ("active", "local", "remote")
    processes = [Mock() for _ in roles]
    error = RuntimeError("rejected replacement")
    allocations = processes.copy()
    if phase == "allocate":
        allocations[failed] = error
        allocated = failed
    else:
        getattr(processes[failed], phase).side_effect = error
        allocated = len(processes)
    settle = Mock(return_value=True)
    retirement = path_pair_runtime.RetiredPathPairScanners(settle, Mock(), logging.getLogger(__name__))
    try:
        with patch.object(path_pair_runtime, "ScannerProcess", side_effect=allocations):
            with pytest.raises(RuntimeError, match="rejected replacement"):
                with path_pair_runtime.prepare_path_pair_runtime(
                        paths, context, None, None, Mock(), retirement=retirement,
                ) as replacement:
                    replacement.start()
                    replacement.prime([("payload", "selected", "Selected")])
    finally:
        retirement.close(2)

    assert settle.call_args_list == [call(process) for process in reversed(processes[:allocated])]


def test_committed_runtime_releases_preparation_cleanup_without_retiring_it(runtime_inputs):
    paths, context = runtime_inputs
    processes = [Mock() for _ in range(3)]
    retirement = Mock(spec=path_pair_runtime.RetiredPathPairScanners)
    with patch.object(path_pair_runtime, "ScannerProcess", side_effect=processes) as construct:
        with path_pair_runtime.prepare_path_pair_runtime(
                paths, context, None, None, Mock(), retirement=retirement,
        ) as replacement:
            replacement.start()

    assert replacement.paths is paths
    assert [entry.kwargs["recycle_scan_worker"] for entry in construct.call_args_list] == [False, False, True]
    assert [entry.kwargs["interval_in_ms"] for entry in construct.call_args_list] == [10, 20, 30]
    retirement.retire_processes.assert_not_called()


@pytest.mark.parametrize("signal_fails", [False, True])
def test_failed_runtime_retains_unsettled_replacement_until_native_retirement(runtime_inputs, signal_fails):
    paths, context = runtime_inputs
    active, local, remote = [Mock(pid=index) for index in range(1, 4)]
    local.start.side_effect = RuntimeError("rejected replacement")
    if signal_fails:
        active.terminate.side_effect = [OSError("failed first signal"), None]
    entered, allow_settle, woke = Event(), Event(), Event()

    def settle(process):
        if process is active and not allow_settle.is_set():
            entered.set()
            return False
        process.close_queues()
        return True

    retirement = path_pair_runtime.RetiredPathPairScanners(settle, woke.set, logging.getLogger(__name__))
    try:
        with patch.object(path_pair_runtime, "ScannerProcess", side_effect=[active, local, remote]):
            with pytest.raises(RuntimeError, match="rejected replacement"):
                with path_pair_runtime.prepare_path_pair_runtime(
                        paths, context, None, None, Mock(), retirement=retirement,
                ) as replacement:
                    replacement.start()
        assert entered.wait(1)
        assert not retirement.available()
        active.close_queues.assert_not_called()
        if signal_fails:
            retirement.close(0)
        allow_settle.set()
        assert woke.wait(2)
        assert retirement.available() is not signal_fails
        assert active.terminate.call_args_list == [call()] * (2 if signal_fails else 1)
        for process in (local, remote):
            process.terminate.assert_called_once_with()
        for process in (active, local, remote):
            process.close_queues.assert_called_once_with()
    finally:
        allow_settle.set()
        retirement.close(2)


def test_retirement_signals_remote_before_a_held_local_join(runtime_inputs):
    paths, _ = runtime_inputs
    active, local, remote = [Mock(pid=index) for index in range(1, 4)]
    entered, release, woke = Event(), Event(), Event()

    def settle(process):
        if process is local and not release.is_set():
            entered.set()
            assert release.wait(5)
            return False
        process.close_queues()
        return True

    retirement = path_pair_runtime.RetiredPathPairScanners(settle, woke.set, logging.getLogger(__name__))
    try:
        retirement.retire(path_pair_runtime.PathPairRuntime(paths, None, None, None, active, local, remote))
        assert entered.wait(1)
        remote.terminate.assert_called_once_with()
        remote.close_queues.assert_not_called()
        release.set()
        assert woke.wait(2)
        for process in (active, local, remote):
            process.terminate.assert_called_once_with()
            process.close_queues.assert_called_once_with()
    finally:
        release.set()
        retirement.close(2)
