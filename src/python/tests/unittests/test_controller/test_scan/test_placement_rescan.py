"""An older placement traversal must leave a moved root to the queued replacement."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime
import os
from threading import Event
from unittest.mock import patch

import pytest

from controller.scan.contract import ScannerError
from system import SystemScanner
from tests.unittests.test_controller.test_scan.test_partial_coverage import _controller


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
        if event not in ("moved", "new_failure", "missing_base"):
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
        assert controller.scans.reconciled("one") == (event == "moved")
        assert ("Failed to scan local path" in caplog.text) == (event == "new_failure")
