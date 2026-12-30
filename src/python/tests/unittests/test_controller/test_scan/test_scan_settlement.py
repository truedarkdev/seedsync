"""Refresh admission must supersede inventory without granting path authority."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import os
from threading import Event
from unittest.mock import patch

import pytest

from system import SystemScanner
from controller.scan.dispatch import scan_retired_roots
from tests.unittests.test_controller.test_scan.test_move_inventory import _summary
from tests.unittests.test_controller.test_scan.test_partial_coverage import _controller, _denied, _during_local_scan


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("blocked", [None, ".hidden", "visible"])
def test_obsolete_manifest_cannot_release_a_newer_placement(tmp_path, blocked, caplog):
    _check_obsolete_manifest(tmp_path, blocked, "transfer_retirement", caplog)


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("blocked", [None, ".hidden", "visible"])
def test_obsolete_recovery_cannot_release_a_newer_placement(tmp_path, blocked, caplog):
    _check_obsolete_manifest(tmp_path, blocked, "failed_completion_move", caplog)


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("blocked", [None, ".hidden", "visible"])
def test_obsolete_retry_scan_cannot_release_a_newer_placement(tmp_path, blocked, caplog):
    _check_obsolete_manifest(tmp_path, blocked, "manual_move_retry", caplog)


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("blocked", [None, ".hidden", "visible"])
def test_obsolete_final_move_cannot_release_a_newer_placement(tmp_path, blocked, caplog):
    _check_obsolete_manifest(tmp_path, blocked, "final_move", caplog)


def _check_obsolete_manifest(tmp_path, blocked, caller, caplog):
    with _controller(tmp_path, tmp_path / "out") as (controller, scan):
        final = tmp_path / "out" / "one"
        stage = tmp_path / "one" / "stage"
        local = controller._Controller__local_scan_process
        updater = controller._Controller__updater
        (final / "first").write_bytes(b"first")
        (final / "hold").mkdir()
        (stage / "transfer").write_bytes(b"payload")
        entered, release = Event(), Event()
        read = SystemScanner.scan_single_if_present

        def between_roots(scanner, name):
            if name == "hold" and not entered.is_set():
                entered.set()
                assert release.wait(5)
            return read(scanner, name)

        with _denied(final / blocked if blocked else tmp_path / "outside"):
            scan()
            progress = controller.scans.evidence().progressive
            if caller in ("failed_completion_move", "manual_move_retry", "final_move"):
                local.force_scan("one", caller=caller)
            else:
                scan_retired_roots(local, [("first", "one", None)])
            with patch.object(SystemScanner, "scan_single_if_present", between_roots), ThreadPoolExecutor(1) as pool:
                work = pool.submit(local.run_loop)
                try:
                    assert entered.wait(2)
                    controller.process()
                    old = local.generation
                    scan_retired_roots(local, [("transfer", "one", None)])
                    local.join(2)
                    assert not local.is_alive() and local.generation == old + 1
                    controller.process()
                    token = updater.begin_final_move_local_root_invalidation("transfer", "one", local.generation)
                    assert token is not None
                    (stage / "transfer").rename(final / "transfer")
                    updater.finish_final_move_local_root_invalidation("transfer", "one", token, True, datetime.now())
                    local.force_scan("one", caller="final_move")
                finally:
                    release.set()
                work.result(3)
            assert not local.has_pending_results()
            controller.process()
            assert progress.has_root_move_invalidation("one", "transfer")
            assert controller.scans.observation("local", "one", "transfer") is None
            assert controller.scans.reconciled("two")
            local.run_loop()
            controller.process()
            assert local.generation == old + 2
            assert not progress.has_root_move_invalidation("one", "transfer")
            assert _summary(controller) == ("up_to_date", 2, 12)
            assert controller.scans.reconciled("one") == (blocked is None)
            if blocked:
                assert controller.scans.observation("local", "one", blocked) is None
                assert progress.access_denied("one", blocked)
            assert not controller._Controller__lftp.queue.called
            assert "Failed to scan local path" not in caplog.text


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("next_pair,fail_next", [("one", False), ("one", True), ("two", False)])
def test_scoped_successor_during_hidden_skip(tmp_path, next_pair, fail_next, caplog):
    with _controller(tmp_path, tmp_path / "out") as (controller, scan):
        final = tmp_path / "out" / "one"
        local = controller._Controller__local_scan_process
        (final / "original").write_bytes(b"old")
        with _denied(final / ".unreadable"):
            scan()
            assert _summary(controller) == ("up_to_date", 1, 3)
            (final / "placed").write_bytes(b"payload")
            local.force_scan("one", caller="final_move")
            local.run_loop()
            generation = local.generation
            local.force_scan(next_pair, caller="path_pair_refresh")
            entered, release = Event(), Event()
            read = SystemScanner.root_names

            def before_manifest(owner, *args, **kwargs):
                entered.set()
                assert release.wait(5)
                if fail_next and owner.path_to_scan == str(final):
                    raise PermissionError(13, "access denied", str(final))
                return read(owner, *args, **kwargs)

            with patch.object(SystemScanner, "root_names", before_manifest), ThreadPoolExecutor(1) as pool:
                work = pool.submit(local.run_loop)
                try:
                    assert entered.wait(2)
                    assert local.current_targeted_scan_token(next_pair) == (local.session_token, generation + 1)
                    controller.process()
                    survey = controller.scans.evidence().progressive.partial_inventory("one")
                    assert survey is not None and survey.token == (local.session_token, generation)
                    assert survey.readable_totals == (2, 10)
                    assert controller.scans.observation("local", "one", ".unreadable") is None
                    if next_pair == "one":
                        assert controller.scans.observation("local", "one", "placed") is None
                        assert _summary(controller) == ("scanning", 1, 3)
                    else:
                        assert _summary(controller) == ("up_to_date", 2, 10)
                finally:
                    release.set()
                    work.result(3)
            controller.process()
            if fail_next:
                assert _summary(controller) == ("stale", 1, 3)
                assert not controller.scans.reconciled("one")
                scan()
            assert _summary(controller) == ("up_to_date", 2, 10)
            assert not controller.scans.reconciled("one")
            assert not [r for r in caplog.records if r.name == "SystemScanner" and r.levelno >= 30]


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("blocked", [".hidden", "visible"])
def test_moved_stage_retry_does_not_inherit_a_previous_access_failure(tmp_path, blocked, caplog):
    with _controller(tmp_path, tmp_path / "out") as (controller, scan):
        final = tmp_path / "out" / "one"
        stage = tmp_path / "one" / "stage"
        local = controller._Controller__local_scan_process
        updater = controller._Controller__updater
        (final / "original").write_bytes(b"old")
        with _denied(final / blocked):
            scan()
            assert _summary(controller) == ("up_to_date", 1, 3)
            progress = controller.scans.evidence().progressive
            assert progress.access_denied("one", blocked)
            assert progress.partial_inventory("one").token == (local.session_token, local.generation)
            name = "moving"
            (stage / name).write_bytes(b"payload")
            local.force_scan("one", caller="transfer_retirement")
            read = SystemScanner.scan_single_if_present

            def failed_read(scanner, root):
                # A successful placement alone now invalidates the old read.
                # Exercise a separate, genuine I/O failure during that read.
                if root == name:
                    raise OSError(5, "in-flight read failed")
                return read(scanner, root)

            with patch.object(local, "_ScannerProcess__publish_result", wraps=local._ScannerProcess__publish_result) as sent, \
                    patch.object(SystemScanner, "scan_single_if_present", failed_read):
                with _during_local_scan(local, name):
                    # Placement finishes between the Stage manifest and its stat.
                    token = updater.begin_final_move_local_root_invalidation(name, "one", local.generation)
                    assert token is not None
                    (stage / name).rename(final / name)
                    updater.finish_final_move_local_root_invalidation(name, "one", token, True, datetime.now())
            failure = sent.call_args.args[0]
            assert failure.failed and failure.is_scan_final and failure.is_targeted_scan
            assert failure.recoverable_failure_path_pair_ids == {"one"}
            assert not failure.local_access_denied_pairs and not failure.partial
            controller.process()
            assert progress.partial_inventory("one") is None
            assert progress.has_root_move_invalidation("one", name)
            assert progress.access_denied("one", blocked) and not controller.scans.reconciled("one")
            assert controller.scans.observation("local", "one", name) is None
            assert controller.scans.observation("local", "one", blocked) is None
            assert _summary(controller) == ("scanning", 1, 3)

            # A disjoint publication cannot revive the previous denial either.
            local.force_scan("two", caller="path_pair_refresh")
            local.run_loop()
            controller.process()
            assert _summary(controller) == ("scanning", 1, 3)
            local.force_scan("one", caller="path_pair_refresh")
            with _during_local_scan(local, name):
                controller.process()
                assert _summary(controller) == ("scanning", 1, 3)
            controller.process()
            assert _summary(controller) == ("up_to_date", 2, 10)
            assert controller.scans.observation("local", "one", blocked) is None
            assert (final / name).read_bytes() == b"payload" and not (stage / name).exists()
            assert not controller._Controller__lftp.queue.called
            warnings = [r for r in caplog.records if r.name == "SystemScanner" and r.levelno >= 30]
            assert bool(warnings) == (blocked == "visible")
        scan()
        assert controller.scans.reconciled("one") and not progress.access_denied("one", blocked)
