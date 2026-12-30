"""An older placement traversal must leave a moved root to the queued replacement."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import errno
from datetime import datetime
import os
from threading import Event
from unittest.mock import Mock, patch

import pytest

from controller import placement_publication, retirement_overlap
from controller.scan.contract import ScannerError
from controller.scan.coverage import PartialInventory, TraversalGaps
from system import SystemScanner
from tests.unittests.test_controller.test_scan.test_partial_coverage import (
    _controller, _denied, _during_local_scan,
)


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("event", [
    "moved", "new_failure", "other_pair", "other_root", "other_generation", "multi",
    "queued_only", "cancelled", "ambiguous", "no_followup", "child", "failed_read", "other_caller",
    "other_session", "hint_error", "missing_base", "unrelated_request",
])
def test_same_generation_placement_rechecks_the_exact_root(tmp_path, event, caplog):
    with _controller(tmp_path, tmp_path / "out") as (controller, scan):
        final = tmp_path / "out/one"
        stage = tmp_path / "one/stage"
        local = controller._Controller__local_scan_process
        updater = controller._Controller__updater
        (final / "hold").mkdir()
        (stage / "transfer").write_bytes(b"payload")
        scan()
        progress = controller.scans.evidence().progressive
        local.force_scan("one", caller="queue_rescan" if event == "other_caller" else "final_move")
        if event == "multi":
            local.force_scan("two", caller="final_move")
        entered, release = Event(), Event()
        visits = []
        read = SystemScanner.scan_single_if_present

        def between_roots(scanner, name):
            if name == "hold" and not entered.is_set():
                entered.set()
                assert release.wait(5)
                if event == "failed_read":
                    raise OSError(5, "in-flight read failed")
            if name == "transfer":
                visits.append(name)
            return read(scanner, name)

        with patch.object(SystemScanner, "scan_single_if_present", between_roots), ThreadPoolExecutor(1) as pool:
            work = pool.submit(local.run_loop)
            try:
                assert entered.wait(2)
                controller.process()
                old = local.generation
                name = "other" if event == "other_root" else "transfer"
                generation = old - 1 if event == "other_generation" else old
                token = updater.begin_final_move_local_root_invalidation(name, "one", generation)
                assert token is not None
                if event == "ambiguous":
                    updater.begin_final_move_local_root_invalidation(name, "one", generation)
                (stage / "transfer").rename(final / "transfer")
                if event != "queued_only":
                    with ExitStack() as stack:
                        if event == "other_session":
                            stack.enter_context(patch.object(local, "_ScannerProcess__session_token", "new-session"))
                        elif event == "hint_error":
                            stack.enter_context(patch.object(local, "committed_move", create=True, side_effect=OSError))
                        updater.finish_final_move_local_root_invalidation(
                            name, "one", token, event != "cancelled", datetime.now(),
                            child_path="transfer/item" if event == "child" else None,
                        )
                if event != "no_followup":
                    caller = "queue_rescan" if event == "unrelated_request" else "final_move"
                    local.force_scan("two" if event == "other_pair" else "one", caller=caller)
            finally:
                release.set()
            work.result(3)
        assert local.generation == old
        if event in ("queued_only", "cancelled", "other_generation", "other_root", "other_session",
                     "hint_error", "child", "failed_read", "ambiguous"):
            assert visits == ([] if event == "failed_read" else ["transfer"])
            assert any(row.failed for row in local.pop_results())
            assert "Failed to scan local path" in caplog.text
            return
        assert not visits
        assert "Local scanner missing root" not in caplog.text
        controller.process()
        assert progress.has_root_move_invalidation("one", "transfer")
        assert controller.scans.observation("local", "one", "transfer") is None
        assert not controller.scans.reconciled("one")
        assert controller.scans.reconciled("two")
        if event == "missing_base":
            stage.rename(tmp_path / "displaced")
            with pytest.raises(ScannerError) as failure:
                local.run_loop()
            assert not failure.value.recoverable
            assert progress.has_root_move_invalidation("one", "transfer")
            return
        if event == "new_failure":
            with patch.object(SystemScanner, "scan_single_if_present", side_effect=OSError(5, "read error")):
                local.run_loop()
        else:
            local.run_loop()
        controller.process()
        assert local.generation == old + 1
        assert not controller._Controller__lftp.queue.called
        assert (final / "transfer").read_bytes() == b"payload"
        assert progress.has_root_move_invalidation("one", "transfer") == (event == "new_failure")
        assert controller.scans.reconciled("one") == (event != "new_failure")
        assert ("Failed to scan local path" in caplog.text) == (event == "new_failure")


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("event", ["multi", "periodic", "other_caller", "coalesced", "inflight", "read", "io_error", "peer_failure"])
def test_real_placement_during_inventory(tmp_path, event, caplog):
    with _controller(tmp_path, tmp_path / "out") as (controller, scan):
        final = tmp_path / "out/one"
        stage = tmp_path / "one/stage"
        (final / "hold").mkdir()
        (stage / "transfer").write_bytes(b"payload")
        (tmp_path / "out/two/peer").write_bytes(b"data")
        scan()
        local = controller._Controller__local_scan_process
        progress = controller.scans.evidence().progressive
        if event != "periodic":
            local.force_scan("one", caller="queue_rescan" if event == "other_caller" else "final_move")
        if event in ("multi", "peer_failure"):
            local.force_scan("two", caller="final_move")
        entered, release = Event(), Event()
        read = SystemScanner.scan_single_if_present

        def pause(scanner, name):
            if event == "peer_failure" and name == "peer":
                raise OSError(5, "peer read failure")
            target = "transfer" if event == "inflight" else "hold"
            if event not in ("read", "io_error") and name == target and not entered.is_set():
                entered.set()
                assert release.wait(5)
            return read(scanner, name)

        create = SystemScanner._SystemScanner__create_system_file

        def paused_read(scanner, entry, **kwargs):
            if event in ("read", "io_error") and entry.name == "transfer" and not entered.is_set():
                entered.set()
                assert release.wait(5)
                if event == "io_error":
                    raise OSError(5, "transfer read failure")
                os.stat(entry.path)
            return create(scanner, entry, **kwargs)

        with patch.object(SystemScanner, "scan_single_if_present", pause), \
                patch.object(SystemScanner, "_SystemScanner__create_system_file", paused_read), \
                ThreadPoolExecutor(1) as pool:
            work = pool.submit(local.run_loop)
            try:
                assert entered.wait(2)
                controller.process()
                old = local.generation
                if event == "coalesced":
                    local.force_scan("one", caller="queue_rescan")
                result = controller._Controller__move_from_staging("transfer", "one")
                assert result is controller.MoveFromStagingResult.COMPLETED
                assert progress.has_root_move_invalidation("one", "transfer")
                assert (final / "transfer").read_bytes() == b"payload"
                assert not (stage / "transfer").exists()
            finally:
                release.set()
            work.result(3)
        if event in ("io_error", "peer_failure"):
            failed = [row for row in local.pop_results() if row.failed]
            assert failed and all(row.unknown_path_pair_ids == (
                {"two"} if event == "peer_failure" else {"one"}) for row in failed)
            assert "Failed to scan local path" in caplog.text
            assert progress.has_root_move_invalidation("one", "transfer")
            return
        assert "Failed to scan local path" not in caplog.text
        controller.process()
        assert progress.has_root_move_invalidation("one", "transfer")
        assert controller.scans.reconciled("two")
        if event in ("multi", "periodic"):
            assert progress.completed_pair_token("two") == (local.session_token, old)
        local.run_loop()
        controller.process()
        assert local.generation == old + 1
        assert not progress.has_root_move_invalidation("one", "transfer")
        assert controller.scans.reconciled("one")
        assert not controller._Controller__lftp.queue.called


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("caller", ["queue-local", "transfer-retirement", "placed-child"])
def test_selected_reader_rechecks_a_committed_stage_visit(tmp_path, caller, caplog):
    with _controller(tmp_path, tmp_path / "out") as (controller, scan):
        local = controller._Controller__local_scan_process
        (tmp_path / "out/two/hold").mkdir()
        (tmp_path / "one/stage/transfer").write_bytes(b"payload")
        scan()
        local.force_scan("two")
        events = {name: (Event(), Event()) for name in ("hold", "transfer")}
        read = SystemScanner.scan_single_if_present

        def pause(scanner, name):
            if name in events:
                entered, release = events[name]
                entered.set()
                assert release.wait(5)
            return read(scanner, name)

        with patch.object(SystemScanner, "scan_single_if_present", pause), ThreadPoolExecutor(1) as pool:
            work = pool.submit(local.run_loop)
            try:
                assert events["hold"][0].wait(2)
                assert local.prioritize_roots("one", ("transfer",), caller=caller)
                assert events["transfer"][0].wait(2)
                controller.process()
                result = controller._Controller__move_from_staging("transfer", "one")
                assert result is controller.MoveFromStagingResult.COMPLETED
                old = local.generation
            finally:
                for _, release in events.values():
                    release.set()
            work.result(3)
            local.join(3)
        assert not local.is_alive()
        assert "Failed to scan local path" not in caplog.text
        assert "Selected Local scan failed" not in caplog.text
        controller.process()
        proof = controller.scans.evidence().progressive
        assert proof.has_root_move_invalidation("one", "transfer")
        assert controller.scans.reconciled("two")
        local.run_loop()
        controller.process()
        assert local.generation == old + 1
        assert not proof.has_root_move_invalidation("one", "transfer")
        assert controller.scans.reconciled("one")
        assert (tmp_path / "out/one/transfer").read_bytes() == b"payload"
        assert not controller._Controller__lftp.queue.called

@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("event", ["native", "linked", "trace_error", "missing"])
def test_stage_removed_before_controller_commit(tmp_path, caplog, event):
    with _controller(tmp_path, tmp_path / "out") as (controller, scan):
        final = tmp_path / "out/one"
        stage = tmp_path / "one/stage"
        (stage / "transfer").write_bytes(b"payload")
        scan()
        local = controller._Controller__local_scan_process
        updater = controller._Controller__updater
        local.force_scan("one", caller="final_move")
        read = SystemScanner.scan_single_if_present
        finish = updater.finish_final_move_local_root_invalidation
        commits = []
        entered, release, missing = Event(), Event(), Event()

        def held(scanner, name):
            if name == "transfer":
                entered.set()
                assert release.wait(5)
                value = read(scanner, name)
                assert value is None
                missing.set()
                return value
            return read(scanner, name)

        def commit(*args, **kwargs):
            if len(args) < 5 or not args[3]:
                return finish(*args, **kwargs)
            assert not (stage / "transfer").exists()
            assert (final / "transfer").read_bytes() == b"payload"
            release.set()
            assert missing.wait(2)
            work.result(2)
            assert controller.scans.evidence().progressive.has_root_move_invalidation("one", "transfer")
            assert not local._ScannerProcess__scan_target_queue.empty()
            commits.append(args[2])
            finish(*args, **kwargs)

        with patch.object(SystemScanner, "scan_single_if_present", held), ThreadPoolExecutor(1) as pool:
            work = pool.submit(local.run_loop)
            assert entered.wait(2)
            controller.process()
            if event == "missing":
                (stage / "transfer").unlink()
                release.set()
                work.result(3)
                assert any(row.failed for row in local.pop_results())
                assert "Failed to scan local path" in caplog.text
                assert not (final / "transfer").exists()
                return
            with patch.object(updater, "finish_final_move_local_root_invalidation", commit), ExitStack() as stack:
                if event == "linked":
                    rename = placement_publication.rename_no_replace

                    def unsupported(src, dst):
                        if src == str(stage / "transfer"):
                            raise OSError(errno.EINVAL, "unsupported")
                        return rename(src, dst)

                    stack.enter_context(patch.object(placement_publication, "rename_no_replace", unsupported))
                if event == "trace_error":
                    trace = Mock()
                    trace.record.side_effect = OSError("trace failed")
                    controller._Controller__context.breadcrumb_trace = trace
                result = controller._Controller__move_from_staging("transfer", "one")
                assert result is controller.MoveFromStagingResult.COMPLETED
        assert "Failed to scan local path" not in caplog.text
        controller.process()
        proof = controller.scans.evidence().progressive
        assert proof.has_root_move_invalidation("one", "transfer")
        token, = commits
        assert proof.committed_root_move("one", "transfer", token) is not None
        local.run_loop()
        controller.process()
        assert proof.committed_root_move("one", "transfer", token) is None
        assert not proof.has_pending_root_move("one", "transfer", token)
        if event != "linked":
            assert not proof.has_root_move_invalidation("one", "transfer")
        # A separate journal replay may have fenced the newer generation.
        assert proof.completed_pair_token("one") == (local.session_token, local.generation)
        assert local._ScannerProcess__scan_target_queue.empty()
        assert not controller._Controller__lftp.queue.called


def test_source_retirement_only_notifies_an_active_matching_publication():
    called = []

    def fail():
        called.append(True)
        raise RuntimeError()

    with retirement_overlap.publishing("source", fail):
        retirement_overlap.source_retired("other")
        with ThreadPoolExecutor(1) as pool:
            pool.submit(retirement_overlap.source_retired, "source").result(2)
        assert not called
        retirement_overlap.source_retired("source")
    retirement_overlap.source_retired("source")
    assert called == [True]


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("event", ["hidden", "visible", "inflight", "namespace", "late_error"])
def test_denial_during_placement(tmp_path, caplog, event):
    with _controller(tmp_path, tmp_path / "out") as (controller, scan):
        final, stage = tmp_path / "out/one", tmp_path / "one/stage"
        blocked = "blocked" if event == "visible" else ".hidden"
        (final / "hold").mkdir()
        (final / "z-peer").write_bytes(b"old")
        (stage / "transfer").write_bytes(b"payload")
        scan()
        local = controller._Controller__local_scan_process
        progress = controller.scans.evidence().progressive
        inventory = controller._Controller__model_builder.local_library_inventory_snapshot
        (final / "z-peer").write_bytes(b"newer")
        peer_visited = Event()
        stat = os.stat
        read = SystemScanner.scan_single_if_present

        def check(path, *args, **kwargs):
            if event == "namespace" and path == str(final) and peer_visited.is_set():
                raise OSError(5, "namespace inaccessible")
            return stat(path, *args, **kwargs)

        def visit(scanner, name):
            if name == "z-peer":
                peer_visited.set()
                if event == "late_error":
                    raise OSError(5, "peer read failure")
            return read(scanner, name)

        with _denied(final / blocked):
            local.force_scan("one", caller="final_move")
            held = "transfer" if event == "inflight" else "hold"
            with patch.object(SystemScanner, "scan_single_if_present", visit), patch("os.stat", check), \
                    _during_local_scan(local, held):
                controller.process()
                generation = local.generation
                moved = controller._Controller__move_from_staging("transfer", "one")
                assert moved is controller.MoveFromStagingResult.COMPLETED
            controller.process()
            assert progress.has_root_move_invalidation("one", "transfer")
            assert not controller.scans.reconciled("one") and controller.scans.reconciled("two")
            assert controller.scans.observation("local", "one", blocked + "/item") is None
            assert controller.scans.observation("local", "one", "transfer") is None
            assert peer_visited.is_set()
            failed = event in ("namespace", "late_error")
            assert ("Failed to scan local path" in caplog.text) == failed
            survey = progress.partial_inventory("one")
            if failed:
                assert survey is None
            else:
                assert survey.awaiting_move and survey.readable_totals is None
                assert survey.observe("transfer") is None and survey.observe(blocked) is None
                assert survey.observe("z-peer").entry.size == 5
                pending = inventory()[1]["one"]
                assert (pending.state, pending.file_count, pending.size) == ("scanning", 2, 10)
            local.run_loop()
            controller.process()
            assert local.generation == generation + 1
            assert not progress.has_root_move_invalidation("one", "transfer")
            assert controller.scans.observation("local", "one", "transfer").state == "present"
            assert controller.scans.observation("local", "one", blocked) is None
            latest = inventory()[1]["one"]
            assert (latest.state, latest.file_count, latest.size) == ("up_to_date", 2, 12)
            warnings = [r for r in caplog.records if r.name == "SystemScanner" and r.levelno >= 30]
            assert len(warnings) == int(event == "visible")
            assert not controller._Controller__lftp.queue.called


def test_deferred_moves_fence_the_old_manifest_even_after_invalidation_release():
    def admit(*denied):
        gaps = TraversalGaps(final=frozenset(denied), deferred_moves=frozenset({"first", "second"}))
        return PartialInventory.admit("one", "local", ("session", 2), gaps, [], frozenset(),
                                      {}, set(), count_readable=True)

    assert admit() is None
    assert admit(()) is None
    survey = admit(("blocked",))
    assert survey.awaiting_move and survey.readable_totals is None
    for path in ("blocked", "first", "second/child"):
        assert survey.observe(path) is None
    assert survey.observe("absent").state == "absent"
    assert not admit(("first", "denied")).can_settle_inventory
