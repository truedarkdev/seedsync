"""Production controller turns with real scanner inputs and controlled transfer observations."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import os
from threading import Event
import time
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from common.path_pair import PathPair
from controller import Controller, retirement_journal
from controller.scan.local_scanner import LocalScanner
from controller.scan.multi_path_active_scanner import MultiPathActiveScanner
from controller.scan.multi_path_scanner import MultiPathLocalScanner
from controller.scan.scanner_process import ScannerProcess
from model import ModelFile
from tests.unittests.test_controller.test_private_copy_controller_isolation import _fixture_controller, _status


@contextmanager
def _downloads(tmp_path):
    controller = _fixture_controller(tmp_path)
    controller._Controller__model.start_download_snapshots()
    controller._Controller__lftp.status.return_value = []
    pairs, stages, local, sources = {}, {}, [], []
    for pair in ("one", "two"):
        stage, remote, final = (tmp_path / pair / leaf for leaf in ("stage", "remote", "final"))
        for directory in (stage, remote, final):
            directory.mkdir(parents=True)
        (remote / "peer").mkdir()
        (remote / "peer" / "payload.bin").write_bytes(b"x" * 100)
        pairs[pair] = PathPair(str(remote), str(final), name=pair, id=pair)
        stages[pair] = str(stage)
        local.append(LocalScanner(str(final), False, staging_path=str(stage), path_pair_id=pair))
        sources.append(LocalScanner(str(remote), False, path_pair_id=pair))
    controller._Controller__path_pairs_by_id = pairs
    controller._Controller__path_pair_staging_paths = stages
    active = MultiPathActiveScanner(stages, use_temp_file=False)
    scans = [ScannerProcess(scanner, 0, False) for scanner in (
        active, MultiPathLocalScanner(local), MultiPathLocalScanner(sources),
    )]
    controller._Controller__active_scanner = active
    controller._Controller__active_scan_process, controller._Controller__local_scan_process, \
        controller._Controller__remote_scan_process = scans
    try:
        for scanner in scans:
            scanner.run_init()
            scanner.run_loop()
        controller.runtime_turn.run()
        assert all(controller.scans.reconciled(pair) for pair in pairs)
        yield controller
    finally:
        controller.exit()
        for scanner in scans:
            scanner.close_queues()


def _add_history(controller, tmp_path):
    name = "placed.bin"
    stage, remote, final = (tmp_path / "one" / leaf for leaf in ("stage", "remote", "final"))
    source, destination = stage / name, final / name
    for path in (source, remote / name):
        path.write_bytes(b"already placed")
        os.utime(path, ns=(1_700_000_000_000_000_000,) * 2)
    roots = str(stage), str(final)
    marker, context = controller._placement_paths.journal(name, "one", str(source), str(destination), roots)
    retirement_journal.publish_regular_link(str(source), str(destination), marker, context, roots, None)
    for scan in (controller._Controller__local_scan_process, controller._Controller__remote_scan_process):
        scan.run_loop()
    return ModelFile.build_file_id(name, "one")


def _submit(controller, action, key):
    events = []
    command = Controller.Command(action, key)
    command.add_callback(SimpleNamespace(
        on_success=lambda: events.append("ok"),
        on_failure=lambda message, code: events.append((message, code)),
    ))
    controller.queue_command(command)
    return events


def _drive(controller, ready):
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        controller.runtime_turn.run()
        if ready():
            return
        time.sleep(0.005)
    pytest.fail("the controller did not publish the expected change")


@pytest.mark.skipif(os.name != "posix", reason="requires descriptor-anchored retirement")
@pytest.mark.parametrize("pair", ["one", "two"])
def test_slow_history_does_not_block_another_download(tmp_path, pair):
    entered, release = Event(), Event()
    read = retirement_journal.settled_regular_final

    def slow(*args):
        entered.set()
        assert release.wait(8), "history barrier timed out"
        return read(*args)

    with _downloads(tmp_path) as controller, patch.object(retirement_journal, "settled_regular_final", slow):
        old = _add_history(controller, tmp_path)
        peer = ModelFile.build_file_id("peer", pair)
        with ThreadPoolExecutor(max_workers=1) as pool:
            turn = pool.submit(controller.runtime_turn.run)
            try:
                assert entered.wait(2), turn.exception(0)
                turn.result(timeout=1)
                blocked = []
                for lock in (controller._Controller__work_state_lock, controller._Controller__model_lock,
                             controller._Controller__persist._ControllerPersist__lock):
                    if lock.acquire(blocking=False):
                        lock.release()
                    else:
                        blocked.append(lock.name)
                assert not blocked, f"storage read retained shared locks {blocked}"
                queued = _submit(controller, Controller.Command.Action.QUEUE, peer)
                _drive(controller, lambda: bool(queued))
                assert queued == ["ok"]
                for count in (12, 48, 73):
                    controller._Controller__lftp.status.return_value = [_status(5, pair, count)]
                    _drive(controller, lambda: controller.get_model_root_updates(pair, [peer])["records"][0][
                        "transferred_size"] == count)
                stopped = _submit(controller, Controller.Command.Action.STOP, peer)
                _drive(controller, lambda: bool(stopped))
                assert stopped == ["ok"]
                controller._Controller__lftp.status.return_value = []
                assert not release.is_set()
            finally:
                release.set()
        _drive(controller, lambda: old in controller._Controller__persist.final_move_succeeded_file_names)
        assert old not in controller._pending_completions
        assert (tmp_path / "one" / "final" / "placed.bin").read_bytes() == b"already placed"


@pytest.mark.skipif(os.name != "posix", reason="requires descriptor-anchored retirement")
@pytest.mark.parametrize("change", ["marker", "lifecycle", "scan"])
def test_stale_history_needs_an_independent_fresh_read(tmp_path, change):
    captured, release, rechecked, finish = Event(), Event(), Event(), Event()
    read = retirement_journal.settled_regular_final

    def hold(*args):
        result = read(*args)
        if not captured.is_set():
            captured.set()
            assert release.wait(5)
        else:
            rechecked.set()
            assert finish.wait(5)
        return result

    with _downloads(tmp_path) as controller, patch.object(retirement_journal, "settled_regular_final", hold):
        key = _add_history(controller, tmp_path)
        try:
            controller.runtime_turn.run()
            assert captured.wait(1)
            assert key not in controller._Controller__persist.final_move_succeeded_file_names
            if change == "lifecycle":
                controller.transfer_lifecycle.advance(key)
            elif change == "marker":
                marker = retirement_journal.marker_path(str(tmp_path / "settings.cfg"), key, "")
                retirement_journal.write(marker, retirement_journal.read(marker))
            else:
                remote = tmp_path / "one" / "remote" / "placed.bin"
                os.utime(remote, ns=(1_701_000_000_000_000_000,) * 2)
                controller._Controller__remote_scan_process.run_loop()
                _drive(controller, lambda: controller._Controller__model_builder.get_remote_source_root(key).mtime_ns
                       == 1_701_000_000_000_000_000)
            release.set()
            controller._Controller__model_builder.request_rebuild()
            _drive(controller, rechecked.is_set)
            assert key not in controller._Controller__persist.final_move_succeeded_file_names
        finally:
            release.set()
            finish.set()
        _drive(controller, lambda: key in controller._Controller__persist.final_move_succeeded_file_names)


def test_close_drops_held_and_queued_checks_and_does_not_wait_for_disk():
    from controller.retirement_reads import Checking, RetirementReads

    first, second, release, finished, woke = Event(), Event(), Event(), Event(), Event()
    calls = []

    def hold(name, event):
        calls.append(name)
        event.set()
        assert release.wait(5)
        finished.set()
        return True

    checks = RetirementReads(woke.set)
    try:
        for key, event in (("first", first), ("second", second), ("queued", Event())):
            request = SimpleNamespace(read=lambda name=key, entered=event: hold(name, entered))
            assert checks.resolve(key, request) is Checking.PENDING
            if key != "queued":
                assert event.wait(1)
        checks.close()
        assert not finished.is_set()
        assert checks.resolve("after", request) is Checking.PENDING
    finally:
        release.set()
        checks.close()
    assert finished.wait(2)
    assert not checks.take_ready()
    assert not woke.is_set()
    assert calls == ["first", "second"]


def test_history_fault_is_unknown_and_next_independent_check_can_finish():
    from controller.retirement_reads import Checking, RetirementReads

    woke = Event()
    reads = RetirementReads(woke.set)

    def fail():
        raise OSError("read failed")

    try:
        for reader, expected in ((fail, None), (lambda: False, False), (lambda: True, True)):
            request = SimpleNamespace(read=reader)
            assert reads.resolve("scope", request) is Checking.PENDING
            assert woke.wait(2)
            assert reads.take_ready()
            assert reads.resolve("scope", request) is expected
            woke.clear()
    finally:
        reads.close()


@pytest.mark.skipif(os.name != "posix", reason="requires descriptor-anchored retirement")
def test_stop_blocks_a_late_history_result(tmp_path):
    captured, release, finished = Event(), Event(), Event()
    read = retirement_journal.settled_regular_final

    def hold(*args):
        result = read(*args)
        captured.set()
        assert release.wait(5)
        finished.set()
        return result

    with _downloads(tmp_path) as controller, patch.object(retirement_journal, "settled_regular_final", hold):
        key = _add_history(controller, tmp_path)
        try:
            controller.runtime_turn.run()
            assert captured.wait(1)
            stopped = _submit(controller, Controller.Command.Action.STOP, key)
            _drive(controller, lambda: bool(stopped))
            # A historical check alone is not an active transfer. The
            # ordinary Stop command correctly refuses an already placed file.
            assert len(stopped) == 1 and stopped[0][1] == 409
            # A separately restored Stop marker still invalidates the probe.
            controller._Controller__persist.stopped_file_names.add(key)
            controller.transfer_lifecycle.advance(key, explicit_stop=True)
        finally:
            release.set()
        assert finished.wait(2)
        controller._Controller__model_builder.request_rebuild()
        controller.runtime_turn.run()
        assert key in controller._Controller__persist.stopped_file_names
        assert key not in controller._Controller__persist.final_move_succeeded_file_names
        assert (tmp_path / "one" / "final" / "placed.bin").read_bytes() == b"already placed"
