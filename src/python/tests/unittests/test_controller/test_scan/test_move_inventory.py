"""Exercise partial inventory through scanner admission, move ownership and summary publication."""

from datetime import datetime
import json
import os

import pytest

from web.handler.model_api import ModelApiHandler
from tests.unittests.test_controller.test_scan.test_partial_coverage import _controller, _denied


def _summary(controller):
    response = ModelApiHandler(controller)._ModelApiHandler__handle_summary()
    assert response.status_code == 200
    row, = (item for item in json.loads(response.body)["path_pairs"] if item["path_pair_id"] == "one")
    return row["local_library_state"], row["local_library_file_count"], row["local_library_size"]


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("blocked", [".hidden", "visible"])
@pytest.mark.parametrize("folder", [False, True])
def test_readable_inventory_waits_for_move_without_claiming_freshness(tmp_path, caplog, blocked, folder):
    with _controller(tmp_path, tmp_path / "out") as (controller, scan):
        final = tmp_path / "out" / "one"
        stage = tmp_path / "one" / "stage"
        name = "moving"
        relative = name + "/leaf" if folder else name
        if folder:
            (stage / name).mkdir()
            (final / name).mkdir()
        (stage / relative).write_bytes(b"payload")
        (final / "peer").write_bytes(b"old")
        updater = controller._Controller__updater
        scanner = controller._Controller__local_scan_process
        with _denied(final / blocked):
            scan()
            assert _summary(controller) == ("up_to_date", 2, 10)
            progress = controller.scans.evidence().progressive
            token = updater.begin_final_move_local_root_invalidation(name, "one", scanner.generation)
            assert token is not None
            (final / "peer").write_bytes(b"changed")
            scan()
            assert progress.has_root_move_invalidation("one", name)
            survey = progress.partial_inventory("one")
            assert survey is not None and survey.token == (scanner.session_token, scanner.generation)
            assert survey.readable_totals is None and survey.awaiting_move
            assert not controller.scans.reconciled("one") and controller.scans.reconciled("two")
            assert controller.scans.observation("local", "one", blocked) is None
            assert controller.scans.observation("local", "one", relative) is None
            assert _summary(controller) == ("scanning", 2, 10)
            (stage / relative).rename(final / relative)
            if folder:
                (stage / name).rmdir()
            updater.finish_final_move_local_root_invalidation(
                name, "one", token, True, datetime.now(), child_path=relative if folder else None,
            )
            scan()
            assert not progress.has_root_move_invalidation("one", name)
            assert _summary(controller) == ("up_to_date", 2, 14)
            assert controller.scans.observation("local", "one", blocked) is None
            assert (final / relative).read_bytes() == b"payload" and not (stage / relative).exists()
            assert not controller._Controller__lftp.queue.called
            warnings = [r.getMessage() for r in caplog.records if r.name == "SystemScanner" and r.levelno >= 30]
            assert warnings == ([] if blocked.startswith(".") else ["Permission denied while enumerating a scan directory"])


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("blocked", ["", "item", "item/child"])
def test_unreadable_library_or_moving_root_still_fails(tmp_path, blocked):
    with _controller(tmp_path, tmp_path / "out") as (controller, scan):
        final = tmp_path / "out" / "one"
        (final / "item/child").mkdir(parents=True)
        (final / "item/child/file").write_bytes(b"old")
        scan()
        scanner = controller._Controller__local_scan_process
        updater = controller._Controller__updater
        token = updater.begin_final_move_local_root_invalidation("item", "one", scanner.generation)
        assert token is not None
        with _denied(final / blocked):
            scan()
            assert not controller.scans.reconciled("one")
            assert controller.scans.observation("local", "one", "item/child/file") is None
            assert _summary(controller) == ("stale", 1, 3)
        updater.finish_final_move_local_root_invalidation("item", "one", token, False)
        scan()
        assert _summary(controller) == ("up_to_date", 1, 3)
