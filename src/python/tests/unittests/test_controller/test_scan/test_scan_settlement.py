"""Refresh admission must supersede inventory without granting path authority."""

from concurrent.futures import ThreadPoolExecutor
import os
from threading import Event
from unittest.mock import patch

import pytest

from system import SystemScanner
from tests.unittests.test_controller.test_scan.test_move_inventory import _summary
from tests.unittests.test_controller.test_scan.test_partial_coverage import _controller, _denied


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
