"""Production controller turns with real scanner inputs and controlled transfer observations."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timedelta
import os
import shutil
import sys
from threading import Event
import time
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from common.path_pair import PathPair
from common.performance_diagnostics import PerformanceDiagnosticsCollector
from controller import Controller, retirement_journal
from controller.scan.local_scanner import LocalScanner
from controller.scan.multi_path_active_scanner import MultiPathActiveScanner
from controller.scan.multi_path_scanner import MultiPathLocalScanner
from controller.scan.scanner_process import ScannerProcess
from lftp import Lftp
from model import ModelFile
from model.transfer import TransferPoll
from tests.unittests.test_controller.test_private_copy_controller_isolation import _fixture_controller, _status


@contextmanager
def _downloads(tmp_path, *, payload_size=100):
    controller = _fixture_controller(tmp_path)
    controller._Controller__model.start_download_snapshots()
    controller._Controller__updater.start_history(controller._placement_paths.config)
    controller._Controller__lftp.status.return_value = []
    pairs, stages, local, sources = {}, {}, [], []
    for pair in ("one", "two"):
        stage, remote, final = (tmp_path / pair / leaf for leaf in ("stage", "remote", "final"))
        for directory in (stage, remote, final):
            directory.mkdir(parents=True)
        (remote / "peer").mkdir()
        (remote / "peer" / "payload.bin").write_bytes(b"x" * payload_size)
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


@pytest.mark.parametrize("change", [
    "none", "replacement", "incomplete", "regression", "stop", "unknown", "changed_scan", "peer_regression",
    "peer_unknown", "stale_return", "stale_pair", "stale_size", "stale_percent", "stale_rounded", "stale_inconsistent",
])
def test_fresh_mirror_counters_precede_an_explicit_rebuild_without_skipping_it(tmp_path, change):
    rounded = change in ("stale_rounded", "stale_inconsistent")
    with _downloads(tmp_path, payload_size=260 if rounded else 100) as controller:
        pairs = ("one", "two")
        keys = [ModelFile.build_file_id("peer", pair) for pair in pairs]
        for key in keys:
            answer = _submit(controller, Controller.Command.Action.QUEUE, key)
            _drive(controller, lambda: answer)
            assert answer == ["ok"]

        builder = controller._Controller__model_builder
        status = controller._lftp_status
        controller._Controller__lftp = Mock(spec=Lftp, last_status_poll_healthy=True)

        def received():
            rows, raw = [], []
            for job, (pair, key) in enumerate(zip(pairs, keys), 1):
                level = 20 if altered == "peer_regression" and pair == "one" else progress
                if rounded and progress == 45:
                    level = 31 if pair == "one" else 46
                row = _status(job + int(altered == "replacement"), pair, level)
                if rounded:
                    # The engine truncates an in-progress total. The model
                    # rounds the same bytes against the whole folder.
                    percent = level * 100 // 259
                    if altered == "stale_inconsistent" and pair == "one":
                        percent -= 1
                    row.total_transfer_state = row.total_transfer_state._replace(size_remote=259, percent_local=percent)
                row.remote_path = str(tmp_path / pair / "remote" / "peer")
                row.local_path = str(tmp_path / pair / "stage") + "/"
                rows.append(row)
                raw.append((key, pair, row.remote_path, row.local_path, row.type, row.state, row.job_correlation))
            result = TransferPoll(rows, True, altered != "incomplete", tuple(raw), True)
            status.accept_native(result, controller._Controller__progress_publication_epoch, None)
            return rows, True

        def turn(reply):
            status.refresh_at()
            controller._get_lftp_status_snapshot = reply
            controller.runtime_turn.run()

        def visible():
            return [controller.get_model_root_updates(pair, [key])["records"][0]["transferred_size"]
                    for pair, key in zip(pairs, keys)]

        progress, altered = 10, "none"
        turn(received)
        progress = 30
        turn(received)
        assert visible() == [30, 30]
        if change.startswith("stale_"):
            # A previous build has already accounted for incomplete local scans.
            # Neither running job depends on local file credit.
            builder.set_unknown_local_path_pair_ids(set(pairs))
        builder.request_rebuild()
        turn(lambda: status.begin_poll(asynchronous=True))
        assert visible() == [30, 30]
        if change.startswith("stale_"):
            assert builder.unknown_local_path_pair_ids_snapshot() == set(pairs)
            assert all(builder.get_local_source_root(key) is None for key in keys)
        if change == "stale_return":
            live = controller._Controller__model
            first = builder.get_remote_source_root(keys[0])
            scoped = builder.build_authoritative_pair_roots("one", [], [first], {"two"})
            assert scoped is not None
            assert builder.authorize_authoritative_pair_delta(live.has_root_file, scoped)
            assert scoped.model.get_file(keys[0]).transferred_size == live.get_file(keys[0]).transferred_size
            builder.adopt_authoritative_pair_delta(live, scoped)
            assert builder.unknown_local_path_pair_ids_snapshot() == {"two"}
            builder.set_unknown_local_path_pair_ids(set(pairs))
        if change == "stop":
            builder.set_stopped_files({keys[0]})
        elif change in ("unknown", "peer_unknown"):
            builder.set_unknown_local_path_pair_ids(set(pairs) if change == "unknown" else {"one"})
        elif change == "changed_scan":
            from system import SystemFile

            roots = [builder.get_remote_source_root(key) for key in keys]
            roots[0] = roots[0].copy(children=[SystemFile("replacement.bin", 100)])
            builder.set_remote_files(roots)
        elif change in ("stale_size", "stale_percent"):
            project = builder.build_read_only_lftp_root_counter_overlays

            def extra_credit(*args, **kwargs):
                result = project(*args, **kwargs)
                field = "transferred_size" if change == "stale_size" else "download_progress"
                result[keys[0]] = replace(result[keys[0]], **{field: 60})
                return result

            builder.build_read_only_lftp_root_counter_overlays = extra_credit
        builder.request_rebuild()
        progress, altered = (20 if change == "regression" else 45), change
        original = builder.build_model
        before_render = []

        def render(**kwargs):
            before_render.append(visible())
            return original(**kwargs)

        with patch.object(builder, "build_model", render):
            turn(received)
        expected = {
            "none": [45, 45], "stale_pair": [45, 45], "peer_regression": [30, 45], "peer_unknown": [30, 45],
            "stale_return": [30, 45], "stale_size": [30, 45], "stale_percent": [30, 45],
            "stale_rounded": [31, 46], "stale_inconsistent": [30, 46],
        }.get(change, [30, 30])
        assert before_render == [expected]
        if change == "peer_regression":
            assert visible() == [30, 45]
        if change in ("none", "stale_pair"):
            assert visible() == [45, 45]
            assert [controller._Controller__model.get_file(key).transferred_size for key in keys] == [45, 45]
        if change.startswith("stale_"):
            assert builder.unknown_local_path_pair_ids_snapshot() == set(pairs)
            assert all(not controller._Controller__model.get_file(key).complete_local_coverage for key in keys)
        if rounded:
            assert visible() == [31, 46]
            assert [controller._Controller__model.get_file(key).download_progress for key in keys] == [12, 18]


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
            turn = pool.submit(_drive, controller, entered.is_set)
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
            _drive(controller, captured.is_set)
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
            _drive(controller, captured.is_set)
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


def test_settings_request_revokes_a_pending_poll_without_mutating_the_model_from_the_web_thread(tmp_path):
    from model import ActiveProgressOverlay

    with _downloads(tmp_path) as controller:
        model = controller._Controller__model
        key = ModelFile.build_file_id("peer", "one")
        file = model.get_file(key)
        file.state = ModelFile.State.DOWNLOADING
        file.remote_size = 100
        file.is_stoppable = True
        file.download_progress = file.transferred_size = 10
        model.update_file(file)
        model.publish_active_lftp_root_counters(
            {key: ActiveProgressOverlay(45, 45, 5, 11)}, {key: (1, "mirror")},
            lambda _: True, lambda _: 0,
        )
        before = model.downloads
        assert model.active_progress_overlay(key) is not None
        with ThreadPoolExecutor(max_workers=1) as pool, controller._Controller__model_lock:
            pool.submit(controller.request_lftp_reconfigure).result(timeout=1)
            assert controller._transfer_settings.requested
            assert model.downloads is before
            assert not controller._lftp_status.idle_authoritative
        controller._get_lftp_status_snapshot()
        assert model.active_progress_overlay(key) == ActiveProgressOverlay(45, 45, None, None)
        assert model.downloads is not before
        visible = model.downloads.scope("one").get(key).record()
        assert (visible["transferred_size"], visible["download_progress"]) == (45, 45)
        assert (visible["downloading_speed"], visible["eta"]) == (None, None)
        model.publish_active_lftp_root_counters(
            {key: ActiveProgressOverlay(27, 27, 8, 9)}, {key: (1, "mirror")},
            lambda _: True, lambda _: 0,
        )
        assert model.active_progress_overlay(key) == ActiveProgressOverlay(45, 45, 8, 9)
        model.expire_transfer_rates(lambda _: 1)
        assert model.active_progress_overlay(key) is None


def test_synchronous_poll_started_before_a_settings_change_cannot_publish_its_result(tmp_path):
    with _downloads(tmp_path) as controller:
        entered, release = Event(), Event()

        def slow():
            entered.set()
            assert release.wait(5)
            return [_status(1, "one", 42)]

        backend = controller._Controller__lftp
        backend.status.side_effect = slow
        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(controller._get_lftp_status_snapshot)
            try:
                assert entered.wait(1)
                controller.request_lftp_reconfigure()
            finally:
                release.set()
            assert result.result(timeout=2) is None
        assert controller._lftp_status.latest is None
        backend.status.side_effect = None
        backend.status.return_value = fresh = [_status(2, "one", 4)]
        assert controller._get_lftp_status_snapshot() == (fresh, True)


def test_initial_and_steady_progress_avoid_all_shared_data_locks(tmp_path):
    with _downloads(tmp_path) as controller:
        pairs = ("one", "two")
        ids = [ModelFile.build_file_id("peer", pair) for pair in pairs]
        callbacks = [_submit(controller, Controller.Command.Action.QUEUE, key) for key in ids]
        _drive(controller, lambda: all(callbacks))
        assert callbacks == [["ok"], ["ok"]]

        def advance(count):
            controller._Controller__lftp.status.return_value = [
                _status(index, pair, count) for index, pair in enumerate(pairs, 1)
            ]
            controller._lftp_status.refresh_at()
            controller.runtime_turn.run()
            summary = controller.get_model_summary()
            for pair, key in zip(pairs, ids):
                updates = controller.get_model_root_updates(pair, [key])
                assert updates["_global_model_version"] == summary["model_version"]
                assert updates["records"][0]["transferred_size"] == count

        with ThreadPoolExecutor(max_workers=1) as pool:
            with (controller.download_starts._lock, controller._Controller__model_lock, controller._Controller__persist.state_transaction(),
                  controller._Controller__command_flow_lock, controller._Controller__work_state_lock):
                for step in (5, 10, 20, 30, 40):
                    pool.submit(advance, step).result(timeout=1)


def test_queue_and_stop_share_one_scan_decision_without_reserving_the_model(tmp_path):
    with _downloads(tmp_path) as controller:
        key = ModelFile.build_file_id("peer", "one")
        other = ModelFile.build_file_id("peer", "two")
        owner = controller.scan_authority
        local, remote = owner.coverage()
        assert {"one", "two"} <= local & remote
        owner.invalidate("local", "two")
        assert "two" in local
        assert not controller.scans.reconciled("two") and controller.scans.reconciled("one")
        owner.reconcile(set(local), None)
        assert controller.scans.reconciled("two")

        def command(action, target):
            responses = _submit(controller, action, target)
            controller._Controller__process_commands()
            return responses

        with (ThreadPoolExecutor(max_workers=1) as pool, controller.download_starts._lock, controller._Controller__model_lock,
              controller._Controller__work_state_lock, controller._Controller__persist.state_transaction()):
            for target in (key, other):
                assert pool.submit(command, Controller.Command.Action.QUEUE, target).result(timeout=1) == ["ok"]
            assert pool.submit(command, Controller.Command.Action.STOP, key).result(timeout=1) == ["ok"]
        assert controller.transfer_lifecycle.epoch(key) > controller.transfer_lifecycle.epoch(other)


@pytest.mark.parametrize("change", ["failure", "closing", "new_queue", "new_stop", "late_queue", "late_stop"])
def test_completed_folder_write_cannot_erase_a_successor(tmp_path, change):
    from controller.controller_persist import ControllerPersist, FolderIntentWrite
    from controller.folder_write_lifecycle import FolderWrites

    with _downloads(tmp_path) as controller:
        key = ModelFile.build_file_id("peer", "one")
        path = str(tmp_path / "controller.json")
        persist = controller._Controller__persist
        controller._Controller__persist_controller_path = path
        controller._Controller__folder_writes = FolderWrites(persist, controller.wake_process, controller.logger)
        prior = ("a" * 64, "b" * 64)
        persist.folder_resume_intents[key] = prior
        persist.to_file(path)
        folders = controller._folder_resume()
        writes = controller._Controller__folder_writes
        entered, release = Event(), Event()
        prepare = persist._prepare_file

        @contextmanager
        def held(filename, serialize):
            with prepare(filename, serialize) as staged:
                if not entered.is_set():
                    assert not ControllerPersist.from_file(staged).folder_resume_intents
                    entered.set()
                    assert release.wait(5)
                    if change == "failure":
                        raise OSError("replacement unavailable")
                yield staged

        def settle():
            _drive(controller, lambda: key not in writes)

        with patch.object(persist, "_prepare_file", held):
            try:
                folders.retire(key)
                assert entered.wait(1) and key in writes and not writes.has_admission()
                assert ControllerPersist.from_file(path).folder_resume_intents[key] == prior
                if change.startswith("late"):
                    release.set()
                    writes._pending[key].future.result(timeout=2)
                    assert not ControllerPersist.from_file(path).folder_resume_intents
                if change.endswith(("stop", "queue")):
                    controller.transfer_lifecycle.advance(key)
                    stop = change.endswith("stop")
                    successor = None if stop else tuple(list(prior))
                    edit = FolderIntentWrite(key, successor, (key, stop))
                    persist.join_folder_intent(persist.write_folder_intent(path, edit))
            finally:
                release.set()
        if change == "closing":
            controller._folder_command_writes().close()
        else:
            settle()
        if change == "failure":
            assert persist.folder_resume_intents[key] is prior
            assert ControllerPersist.from_file(path).folder_resume_intents[key] == prior
            folders.retire(key)
            settle()
        saved = ControllerPersist.from_file(path)
        assert saved.folder_resume_intents == persist.folder_resume_intents == (
            {key: prior} if change.endswith("queue") else {})
        assert saved.stopped_file_names == persist.stopped_file_names == ({key} if change.endswith("stop") else set())


def test_reset_snapshot_survives_a_peer_settlement(tmp_path):
    from controller.queue_resets import JournalReset, QueueResets
    from controller.placement_commands import ScopedOwnerOverlap

    active, stop, reading, release = Event(), Event(), Event(), Event()
    owner = QueueResets(lambda: None)
    first, peer = (ModelFile.build_file_id(item, "one") for item in ("first", "peer"))
    outcomes = []
    compare = ScopedOwnerOverlap.__call__

    def held(check, current):
        if check.key == first:
            active.set()
            assert stop.wait(4)

    def pause(scope, key):
        if key == first:
            reading.set()
            assert release.wait(4)
        return compare(scope, key)

    try:
        with patch.object(JournalReset, "run", held), ThreadPoolExecutor(1) as reader:
            for name, key in (("first", first), ("peer", peer)):
                owner.submit(JournalReset((str(tmp_path), str(tmp_path)), None, None, name, key),
                             lambda: True, outcomes.append)
            assert active.wait(1)
            owner.pending[peer].future.result(timeout=2)
            with patch.object(ScopedOwnerOverlap, "__call__", pause):
                snapshot = reader.submit(owner.overlaps, "peer", "one")
                try:
                    assert reading.wait(1)
                    owner.settle()
                    assert list(owner.pending) == [first] and outcomes == [True]
                finally:
                    release.set()
                assert snapshot.result(timeout=1)
            assert not owner.overlaps("peer", "one")
            assert owner.overlaps("first/child", "one") and not owner.overlaps("first", "two")
    finally:
        stop.set()
        owner.close()


@pytest.mark.parametrize("reset_fails", [False, True])
def test_queue_receipt_does_not_revoke_a_job_seen_during_journal_reset(tmp_path, reset_fails):
    from controller.queue_resets import JournalReset, QueueResets

    entered, release = Event(), Event()

    def hold_reset(check, current):
        entered.set()
        assert release.wait(5)
        if reset_fails:
            raise OSError("journal unavailable")

    with _downloads(tmp_path) as controller:
        key = ModelFile.build_file_id("peer", "one")
        resets = controller._queue_resets = QueueResets(controller.wake_process)

        def observed(job, count, speed):
            sample = _status(job, "one", count)
            sample.total_transfer_state = sample.total_transfer_state._replace(speed=speed)
            controller._Controller__lftp.status.return_value = [sample]
            controller._lftp_status.next_poll_at = None
            controller._lftp_status.idle_authoritative = False

            def read():
                return controller.get_model_root_updates("one", [key])["records"][0]

            _drive(controller, lambda: read()["downloading_speed"] == speed)
            return read()["transferred_size"]

        try:
            with patch.object(JournalReset, "run", hold_reset):
                result = _submit(controller, Controller.Command.Action.QUEUE, key)
                _drive(controller, entered.is_set)
                assert observed(7, 34, 101) == 34
                assert not result
                release.set()
                _drive(controller, lambda: bool(result))
                assert result == ["ok"]
            assert observed(7, 36, 102) == 36
            # A rounded folder estimate can drop as a child leaves the report.
            assert observed(7, 35, 103) == 36
            assert observed(7, 38, 104) == 38
            assert observed(8, 1, 105) == 1
        finally:
            release.set()
            resets.close()


def test_superseded_reset_cannot_publish_a_newer_queues_epoch_or_clear_its_stop(tmp_path):
    from controller.queue_admission import QUEUE_ADMISSION_CHANGED
    from controller.queue_resets import JournalReset, QueueResets

    entered, release = Event(), Event()

    def held(check, current):
        entered.set()
        assert release.wait(3)

    with _downloads(tmp_path) as controller:
        key = ModelFile.build_file_id("peer", "one")
        resets = controller._queue_resets = QueueResets(controller.wake_process)
        persist = controller._Controller__persist
        try:
            with patch.object(JournalReset, "run", held):
                result = _submit(controller, Controller.Command.Action.QUEUE, key)
                _drive(controller, entered.is_set)
                assert not result and key in resets.pending
                controller._Controller__pending_queues.next_sequence(key)
                controller.transfer_lifecycle.advance(key)
                current = controller.transfer_lifecycle.epoch(key)
                persist.stopped_file_names.add(key)
                persist.final_move_succeeded_file_names.add(key)
                release.set()
                resets.pending[key].future.result(timeout=1)
                resets.settle()
                assert result == [(QUEUE_ADMISSION_CHANGED.message, QUEUE_ADMISSION_CHANGED.status)]
                assert key in persist.stopped_file_names and key in persist.final_move_succeeded_file_names
                assert controller.transfer_lifecycle.epoch(key) == current
        finally:
            release.set()
            resets.close()


def test_fresh_folder_queue_checks_authority_before_the_next_wide_render(tmp_path):
    from controller.folder_commands import FolderWriteAuthority
    from controller.folder_write_lifecycle import FolderWrites
    from controller.queue_admission import QueueStagingAuthority

    with _downloads(tmp_path) as controller:
        controller.decisions.start()
        persist = controller._Controller__persist
        controller._Controller__persist_controller_path = str(tmp_path / "controller.json")
        controller._Controller__persist_controller_state = lambda: persist.to_file(controller._Controller__persist_controller_path)
        controller._Controller__persist_controller_state()
        controller._Controller__folder_writes = FolderWrites(persist, controller.wake_process, controller.logger)
        cfg = controller._Controller__context.config.lftp
        cfg.protocol, cfg.remote_address, cfg.remote_port, cfg.remote_username = "sftp", "test", 22, "test"
        controller._Controller__context.config.general.exclude_patterns = ""
        controller._Controller__explicit_staging_path_configured = True
        backend = controller._Controller__lftp = Mock(spec=Lftp)
        backend.last_status_poll_healthy = True
        backend._status_with_private_census.return_value = ([], True, True)
        backend.status.return_value = []
        backend.queue.return_value = True
        owner = controller._Controller__lftp_owner
        updater = controller._Controller__updater
        key = ModelFile.build_file_id("peer", "one")
        assert controller._folder_resume().identity(controller._Controller__model.get_file(key)) is not None
        started, allow = Event(), Event()
        native = FolderWriteAuthority.native_current
        checks = []

        def guarded(authority, dispatch):
            started.set()
            assert dispatch.folder_queue_authority is not None
            assert allow.wait(3)
            checks.append(native(authority, dispatch))
            return checks[-1]

        with patch.object(FolderWriteAuthority, "native_current", guarded), \
                patch.object(owner, "submit", wraps=owner.submit) as submit, \
                patch.object(updater, "update", wraps=updater.update) as render:
            reply = _submit(controller, Controller.Command.Action.QUEUE, key)
            try:
                for _ in range(100):
                    render.reset_mock()
                    controller.runtime_turn.run()
                    if any(call.args[0].action == "queue" for call in submit.call_args_list):
                        break
                    time.sleep(0.005)
                assert started.wait(1)
                assert key in persist.folder_resume_intents
                assert not reply
                render.assert_not_called()
                # Waiting on a worker must never starve another file's model turn.
                controller.runtime_turn.run()
                render.assert_called_once()
            finally:
                allow.set()
            _drive(controller, lambda: bool(reply))
            assert reply == ["ok"]
            assert checks == [QueueStagingAuthority.CURRENT]
            controller._Controller__lftp.queue.assert_called_once()


def test_foreign_folder_proof_cannot_authorize_a_replaced_queue(tmp_path):
    from controller.controller_persist import FolderIntentWrite
    from controller.folder_commands import FolderWriteAuthority
    from controller.queue_admission import QueueStagingAuthority
    from controller.queue_dispatch import FolderQueueAuthority
    from controller.queue_dispatch_registry import PendingQueueDispatch

    with _downloads(tmp_path) as controller:
        controller.decisions.start()
        registry = controller._Controller__pending_queues
        key = ModelFile.build_file_id("peer", "one")
        launch = PendingQueueDispatch(time.monotonic(), operation_sequence=registry.next_sequence(key))
        assert registry.reserve(key, launch)
        launch.folder_queue_authority = FolderQueueAuthority(
            object(), "one", FolderIntentWrite(key, ("source", "root")), ([], []), False,
        )
        owner = controller._folder_command_writes().authority
        observed = controller.process_wake_generation()
        with ThreadPoolExecutor() as pool, patch.object(FolderWriteAuthority, "plan_current") as plan:
            ready = pool.submit(owner.native_current, launch)
            assert controller.wait_for_process_wake(observed, 1)
            assert not ready.done()
            replacement = PendingQueueDispatch(time.monotonic(), operation_sequence=registry.next_sequence(key))
            assert registry.reserve(key, replacement)
            controller.runtime_turn.run()
            assert ready.result(timeout=1) is QueueStagingAuthority.CHANGED
            plan.assert_not_called()


def test_foreign_relocation_rechecks_live_dispatch_after_directory_probe(tmp_path):
    from dataclasses import replace
    from common import PathPairError

    with _downloads(tmp_path) as controller:
        controller.decisions.start()
        pair = controller._Controller__path_pairs_by_id["one"]
        other = controller._Controller__path_pairs_by_id["two"]
        selected = replace(pair, local_path=pair.local_path + "/.")
        relocations = controller.pair_relocations
        key = ModelFile.build_file_id("peer", pair.id)
        with ThreadPoolExecutor() as pool:
            observed = controller.process_wake_generation()
            answer = pool.submit(relocations.reserve, pair, selected)
            assert controller.wait_for_process_wake(observed, 1)
            assert not answer.done()
            assert controller._pair_work.begin_dispatch(key, pair.id, set())
            controller.decisions.serve()
            with pytest.raises(PathPairError, match="busy"):
                answer.result(timeout=1)
            controller._pair_work.dispatching.discard(key)
            assert not controller._pair_work.reserved(pair.id)

            observed = controller.process_wake_generation()
            idle = pool.submit(relocations.reserve, pair, selected)
            assert controller.wait_for_process_wake(observed, 1)
            controller.runtime_turn.run()
            idle.result(timeout=1)
            assert controller._pair_work.reserved(pair.id)
            assert not controller._pair_work.reserved(other.id)
            responses = _submit(controller, Controller.Command.Action.QUEUE, ModelFile.build_file_id("peer", other.id))
            _drive(controller, lambda: responses)
            assert responses == ["ok"]
            pool.submit(relocations.release, pair.id).result(timeout=1)
            assert not controller._pair_work.reserved(pair.id)


@pytest.mark.parametrize("pair", ["one", "two"])
def test_slow_journal_listing_does_not_consume_a_download_turn(tmp_path, pair):
    entered, release = Event(), Event()
    calls = []
    original = retirement_journal.names

    def hold(config):
        calls.append(config)
        entered.set()
        assert release.wait(8)
        return original(config)

    with _downloads(tmp_path) as controller, patch.object(retirement_journal, "names", hold):
        peer = ModelFile.build_file_id("peer", pair)
        controller._Controller__model_builder.request_rebuild()
        with ThreadPoolExecutor(max_workers=1) as pool:
            turn = pool.submit(_drive, controller, entered.is_set)
            try:
                assert entered.wait(2)
                turn.result(timeout=1)
                queued = _submit(controller, Controller.Command.Action.QUEUE, peer)
                _drive(controller, lambda: bool(queued))
                assert queued == ["ok"]
                for count in (12, 48, 73):
                    controller._Controller__lftp.status.return_value = [_status(5, pair, count)]
                    _drive(controller, lambda: controller.get_model_root_updates(pair, [peer])["records"][0][
                        "transferred_size"] == count)
                stopped = _submit(controller, Controller.Command.Action.STOP, peer)
                _drive(controller, lambda: bool(stopped))
                assert stopped == ["ok"] and not release.is_set()
                assert calls == [str(tmp_path / "settings.cfg")]
            finally:
                release.set()


@pytest.mark.parametrize("reason", ["missing-journal", "scan-only", "pending"])
def test_stale_journal_hint_never_authorizes_a_new_transfer(tmp_path, reason):
    """Simulate a marker removed between discovery and the guarded physical read."""
    from controller.placement_paths import RetirementJournals

    key = ModelFile.build_file_id("peer", "one")
    staged = tmp_path / "one" / "stage" / "peer"
    final = tmp_path / "one" / "final" / "peer"
    marker = retirement_journal.marker_name(key)
    discovered = []
    unsettled = RetirementJournals.unsettled

    def stale(journals, model, names):
        stale_hint = reason == "missing-journal"
        keys = unsettled(journals, model, {marker} if stale_hint else set())
        assert keys == ({key} if stale_hint else set())
        discovered.append(key)
        return keys

    with _downloads(tmp_path) as controller:
        staged.mkdir()
        payload = staged / "payload.bin"
        payload.write_bytes(b"y" * 100)
        os.utime(payload, ns=(1_600_000_000_000_000_000,) * 2)
        assert not (tmp_path / marker).exists()
        if reason != "scan-only":
            controller._pending_completions.add(("peer", "one", "one"))
        controller._Controller__local_scan_process.run_loop()
        with patch.object(RetirementJournals, "unsettled", stale):
            for _ in range(3):
                controller._Controller__model_builder.request_rebuild()
                controller.runtime_turn.run()
                if final.exists():
                    break
        assert discovered
        assert not final.exists() and payload.read_bytes() == b"y" * 100
        assert key not in controller._Controller__persist.final_move_succeeded_file_names
        assert key not in controller._Controller__persist.downloaded_file_names
        remote = tmp_path / "one" / "remote" / "peer" / "payload.bin"
        payload.write_bytes(remote.read_bytes())
        os.utime(payload, ns=(remote.stat().st_mtime_ns,) * 2)
        controller._Controller__local_scan_process.run_loop()
        _drive(controller, lambda: key in controller._Controller__persist.final_move_succeeded_file_names)
        assert not staged.exists() and (final / "payload.bin").read_bytes() == remote.read_bytes()


def test_active_scanner_keeps_a_retired_mirror_visible_until_its_local_scan(tmp_path):
    """The last live row was rebuilt at 99% while Local was still missing this folder."""
    with _downloads(tmp_path) as controller:
        key = ModelFile.build_file_id("peer", "one")
        engine = controller._Controller__lftp
        model = controller._Controller__model

        def update(amount):
            controller._lftp_status.next_poll_at = None
            engine.status.return_value = [] if amount is None else [_status(1, "one", amount)]
            controller.runtime_turn.run()
            return model.get_file(key)

        queued = _submit(controller, Controller.Command.Action.QUEUE, key)
        _drive(controller, lambda: queued)
        assert queued == ["ok"]
        assert update(30).state == ModelFile.State.DOWNLOADING

        # A concurrent local result covering another root forces a structural
        # publication, so there is no separate progress overlay to hide a gap.
        final = tmp_path / "one" / "final"
        (final / "other.bin").write_bytes(b"z")
        controller._Controller__local_scan_process.run_loop()
        stage = tmp_path / "one" / "stage" / "peer"
        stage.mkdir()
        payload = stage / "payload.bin"
        payload.write_bytes(b"x" * 60)
        controller._Controller__active_scanner.set_active_files([("peer", "one", "one")])
        controller._Controller__active_scan_process.run_loop()
        row = update(99)
        assert row.state == ModelFile.State.DOWNLOADING
        assert (row.local_size, row.transferred_size) == (60, 99)
        assert controller._Controller__model_builder.get_local_source_root(key) is None
        assert model.active_progress_overlay(key) is None

        payload.write_bytes(b"x" * 100)
        remote = tmp_path / "one" / "remote" / "peer" / "payload.bin"
        os.utime(payload, ns=(remote.stat().st_mtime_ns,) * 2)
        for _ in range(2):
            row = update(None)
            assert key in controller._pending_completions.folders
            assert row.state == ModelFile.State.DOWNLOADING
            assert (row.download_progress, row.transferred_size) == (99, 99)
            assert row.downloading_speed is None and not row.complete_local_coverage
            assert payload.exists() and not (final / "peer").exists()

        controller._Controller__local_scan_process.run_loop()
        _drive(controller, lambda: model.get_file(key).state == ModelFile.State.DOWNLOADED)
        assert key not in controller._pending_completions
        assert (final / "peer" / "payload.bin").read_bytes() == remote.read_bytes()
        assert not payload.exists()


@pytest.mark.parametrize("location", ["stage", "final"])
def test_verify_finished_folder_before_a_slow_sibling_in_the_same_pair(tmp_path, location):
    from system import SystemScanner

    with _downloads(tmp_path) as controller:
        key = ModelFile.build_file_id("peer", "one")
        queued = _submit(controller, Controller.Command.Action.QUEUE, key)
        _drive(controller, lambda: queued)
        assert queued == ["ok"]
        model = controller._Controller__model

        def poll(rows):
            controller._lftp_status.next_poll_at = None
            controller._Controller__lftp.status.return_value = rows
            controller.runtime_turn.run()

        poll([_status(1, "one", 90)])
        assert model.get_file(key).state == ModelFile.State.DOWNLOADING
        (tmp_path / "one" / location / "a-large-folder").mkdir()
        stage = tmp_path / "one" / "stage" / "peer"
        stage.mkdir()
        source = tmp_path / "one" / "remote" / "peer" / "payload.bin"
        payload = stage / "payload.bin"
        payload.write_bytes(source.read_bytes())
        os.utime(payload, ns=(source.stat().st_mtime_ns,) * 2)
        poll([])
        assert key in controller._pending_completions

        entered, release = Event(), Event()
        scan_one = SystemScanner.scan_single_if_present

        def hold(scanner, name):
            if name == "a-large-folder":
                entered.set()
                assert release.wait(5)
            return scan_one(scanner, name)

        with patch.object(SystemScanner, "scan_single_if_present", hold), ThreadPoolExecutor(1) as pool:
            worker = pool.submit(controller._Controller__local_scan_process.run_loop)
            try:
                assert entered.wait(1), worker.exception(0)
                _drive(controller, lambda: model.get_file(key).state == ModelFile.State.DOWNLOADED)
                assert not worker.done()
                assert key not in controller._pending_completions
                assert (tmp_path / "one" / "final" / "peer" / "payload.bin").read_bytes() == source.read_bytes()
                assert not payload.exists()
            finally:
                release.set()
            worker.result(timeout=2)
        controller.runtime_turn.run()
        assert model.get_file(key).state == ModelFile.State.DOWNLOADED


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="requires Linux mount identity")
@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("unverified", [False, True])
def test_refreshing_peer_progress_does_not_rebuild_an_unchanged_pending_folder(tmp_path, pair, unverified):
    with _downloads(tmp_path) as owner:
        diagnostics = PerformanceDiagnosticsCollector(lambda: True)
        owner._Controller__context.performance_diagnostics = diagnostics
        root = tmp_path / "one"
        remote, stage, final = (root / side / "pending" for side in ("remote", "stage", "final"))
        remote.mkdir()
        (final if unverified else stage).mkdir()
        (remote / "leaf").write_bytes(b"data")
        if unverified:
            # Size coverage alone cannot prove this Final tree's identity.
            (final / "leaf").write_bytes(b"data")
            os.utime(final / "leaf", (1_700_000_000,) * 2)
        else:
            (stage / "leaf").write_bytes(b"da")
        owner._Controller__local_scan_process.run_loop()
        owner._Controller__remote_scan_process.run_loop()
        owner.runtime_turn.run()
        target = ModelFile.build_file_id("pending", "one")
        peer = ModelFile.build_file_id("peer", pair)
        assert owner.scans.reconciled("one")
        assert owner._Controller__model.get_file(target).complete_local_coverage is unverified
        queued = _submit(owner, Controller.Command.Action.QUEUE, peer)
        _drive(owner, lambda: queued)
        assert queued == ["ok"]
        pending = owner._pending_completions
        pending.add(("pending", "one", None))
        owner._Controller__lftp = Mock(spec=Lftp, last_status_poll_healthy=True)
        state = owner._lftp_status

        def healthy():
            row = _status(1, pair, progress)
            row.remote_path = str(tmp_path / pair / "remote" / "peer")
            row.local_path = str(tmp_path / pair / "stage") + "/"
            rows = [row]
            raw = (peer, pair, row.remote_path, row.local_path, row.type, row.state, row.job_correlation)
            state.accept_native(TransferPoll(rows, True, True, (raw,), True),
                                owner._Controller__progress_publication_epoch, None)
            return rows, True

        def turn(reply):
            state.refresh_at()
            owner._get_lftp_status_snapshot = reply
            owner.runtime_turn.run()
            return diagnostics.snapshot()["counters"]

        progress = 10
        first = turn(healthy)
        builder = owner._Controller__model_builder
        assert builder.has_complete_local_coverage(target) is unverified
        assert not builder.has_verified_complete_staging_remote_identity(target)
        assert owner._Controller__model.get_file(target).complete_local_coverage is unverified
        assert pending.authority_rebuilt(target)
        assert pending.awaiting_source(target)
        assert first["model_rebuild_deferred_move_pending"] == 1
        assert first["model_rebuild_completion_gate"] == 1
        for progress in (20, 30, 40):
            turn(lambda: state.begin_poll(asynchronous=True))
            assert state.latest is None and target in pending and final.exists() is unverified
            current = turn(healthy)
            assert owner.get_model_root_updates(pair, [peer])["records"][0]["transferred_size"] == progress
            assert current["model_rebuild_deferred_move_pending"] == 1
            assert current["model_rebuild_completion_gate"] == 1
            assert current["model_update_choice_full"] == first["model_update_choice_full"]
        assert current["model_update_choice_active"] > first["model_update_choice_active"]

        # A timeout cannot supply the incomplete folder's missing bytes.
        # Complete but unverified metadata must still be rechecked.
        for expired in (False, True):
            if expired:
                state.expires_at = datetime.now() - timedelta(seconds=1)
                state.healthy_lease = (state.expires_at, owner._Controller__progress_publication_epoch)
                turn(lambda: state.begin_poll(asynchronous=True))
            else:
                turn(lambda: ([], False))
                assert state.retry_active
                # The asynchronous owner has no new census during cooldown.
                # A cached positive row must not become healthy placement proof.
                state.begin_poll(asynchronous=True)
                state.next_poll_at = datetime.now() + timedelta(seconds=5)
                owner._get_lftp_status_snapshot = Mock(side_effect=AssertionError("premature retry"))
                owner.runtime_turn.run()
                owner._get_lftp_status_snapshot.assert_not_called()
                assert pending.authority_rebuilt(target) is (not unverified)
                turn(lambda: state.begin_poll(asynchronous=True))
            assert pending.authority_rebuilt(target) is (not unverified)
            assert target in pending and final.exists() is unverified
            assert owner.get_model_root_updates(pair, [peer])["records"][0]["transferred_size"] == progress
            progress += 10
            current = turn(healthy)
            expected = 1 + (int(expired) + 1 if unverified else 0)
            assert current["model_rebuild_deferred_move_pending"] == expected
            if not unverified:
                assert current["model_update_choice_full"] == first["model_update_choice_full"]
            assert pending.awaiting_source(target)
            assert owner.get_model_root_updates(pair, [peer])["records"][0]["transferred_size"] == progress

        # A scan can require a full render while a disjoint poll is in flight.
        # Revisiting placement must keep only the incomplete negative check.
        builder.request_rebuild()
        during = turn(lambda: state.begin_poll(asynchronous=True))
        assert during["model_update_choice_full"] == current["model_update_choice_full"] + 1
        assert target in pending and final.exists() is unverified
        progress += 10
        after = turn(healthy)
        assert owner.get_model_root_updates(pair, [peer])["records"][0]["transferred_size"] == progress
        if not unverified:
            assert after["model_update_choice_full"] == during["model_update_choice_full"]
            assert after["model_rebuild_deferred_move_pending"] == during["model_rebuild_deferred_move_pending"]
            assert pending.awaiting_source(target)

        if unverified:
            # A metadata-only scan change must still permit rediscovery.
            os.utime(final / "leaf", ns=((remote / "leaf").stat().st_mtime_ns,) * 2)
        else:
            shutil.copy2(remote / "leaf", stage / "leaf")
        scanner = owner._Controller__local_scan_process
        generation = scanner.root_scan_authority_snapshot("one")[2]
        # A periodic pass may yield this pair briefly while an earlier
        # result is consumed. Drive the scheduler until it revisits the leaf.
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            scanner.run_loop()
            if scanner.root_scan_authority_snapshot("one")[2] > generation:
                break
            time.sleep(0.02)
        assert scanner.root_scan_authority_snapshot("one")[2] > generation
        turn(lambda: state.begin_poll(asynchronous=True))
        assert target in pending and final.exists() is unverified
        turn(healthy)
        _drive(owner, lambda: target not in pending and (final / "leaf").exists())
        assert (final / "leaf").read_bytes() == b"data"
