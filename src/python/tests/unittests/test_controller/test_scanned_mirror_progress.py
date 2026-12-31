"""A scanner can see some of a running mirror before its peers finish."""
import os
import shutil
import sys
from unittest.mock import patch

import pytest

from controller.child_placement import NativeChildScanPublication
from lftp import LftpJobStatus
from model import ModelFile
from tests.unittests.test_controller.test_default_mirror_handoff import _default_mirror_controller
from tests.unittests.test_controller.test_deferred_regular_handoff import _record


@pytest.mark.skipif(sys.platform != "linux", reason="requires native staging")
@pytest.mark.parametrize("scan", ["local", "both"])
@pytest.mark.parametrize("event", [
    "omitted", "fresh_count", "changed_job", "changed_source", "smaller_total", "revoked",
    "zero", "stopped", "arrival", "arrival_during_move", "replacement", "active_refresh", "disappeared",
    "mismatch", "partial", "active_reset", "empty", "queued",
])
def test_scanned_mirror_progress(tmp_path, scan, event):
    # A full staged child can finish preparing between scripted polls. Keep
    # its placement from fencing a scan until the test opens that fence.
    with _default_mirror_controller(tmp_path) as fixture, \
            patch.object(NativeChildScanPublication, "ready", return_value=False):
        owner, remote, stage, final, active, local, sources, poll, _ = fixture
        key = ModelFile.build_file_id("batch", "one")
        builder = owner._Controller__model_builder

        def local_names():
            tree = builder.get_local_source_root(key)
            assert tree is not None
            return {child.name for child in tree.iter_children()}

        folder = remote / "batch"
        folder.mkdir()
        for name in "abc":
            path = folder / name
            path.write_bytes(b"x" * 1000)
            os.utime(path, (1700000000,) * 2)
        for process in active, local, sources:
            process._ScannerProcess__run_inline_scan()
        poll([])

        def sample(total, counts, number=1, queued=False):
            status = LftpJobStatus.State.QUEUED if queued else LftpJobStatus.State.RUNNING
            job = LftpJobStatus(number, LftpJobStatus.Type.MIRROR, status, "batch", "")
            job.path_pair_id = "one"
            if not queued:
                job.total_transfer_state = job.TransferState(total, 3000, total // 30, 8, 1)
            for name, count in zip("abc", counts, strict=True):
                if count is not None and not queued:
                    job.add_active_file_transfer_state(name, job.TransferState(count, 1000, count // 10, 8, 1))
            poll([job])
            rows = owner.get_model_page("one", 10, parent_file_id=job.file_id)["records"]
            return {r["name"]: r for r in rows}

        original = sample(800, [280, 170, 350])
        assert all(not r["local_present"] for r in original.values())
        initial = stage / "batch"
        initial.mkdir()
        (initial / "b").write_bytes(b"x" * 790)
        shutil.copy2(folder / "c", initial / "c")
        local._ScannerProcess__run_inline_scan()
        if scan == "both":
            active._ScannerProcess__run_inline_scan()
        seen = sample(2600, [880, 730, 990])
        assert not seen["a"]["local_present"] and seen["c"]["local_size"] == 1000
        assert seen["a"]["transferred_size"] == 880 and seen["c"]["transferred_size"] == 990
        shutil.copy2(folder / "a", initial / "a")
        if event in ("mismatch", "partial", "empty", "active_reset"):
            for name in "ac":
                path = initial / name
                if event == "mismatch":
                    os.utime(path, (1700000100,) * 2)
                else:
                    path.write_bytes(b"x" * (340 if event == "partial" else 0))
            if event != "active_reset":
                local._ScannerProcess__run_inline_scan()
            active._ScannerProcess__run_inline_scan()
        elif event == "changed_source":
            for name in "ac":
                os.utime(folder / name, (1700000010,) * 2)
            sources._ScannerProcess__run_inline_scan()
        elif event == "revoked":
            builder.evict_transfer_progress_for_lifecycle(
                {seen[name]["file_id"] for name in "ac"})
        elif event == "stopped":
            owner._Controller__persist.stopped_file_names.update(seen[name]["file_id"] for name in "ac")
        elif event in ("arrival", "arrival_during_move", "replacement", "disappeared"):
            if event in ("replacement", "disappeared"):
                (initial / "c").unlink()
                if event == "replacement":
                    shutil.copy2(folder / "c", initial / "c")
            local._ScannerProcess__run_inline_scan()
        elif event == "active_refresh":
            active._ScannerProcess__run_inline_scan()

        omitted = [None, 880, None]
        counts = {"zero": [0, 880, 0], "fresh_count": [920, 880, 995]}.get(event, omitted)
        total = 400 if event == "smaller_total" else 2880
        if event == "arrival_during_move":
            # A move starting after the scan protects the earlier inventory.
            updater = owner._Controller__updater
            token = updater.begin_final_move_local_root_invalidation("batch", "one", local.generation)
            assert token is not None
            try:
                builder.request_rebuild()
                held = sample(total, counts)
                assert local_names() == {"b", "c"}
                assert held["c"]["transferred_size"] == 990
            finally:
                updater.finish_final_move_local_root_invalidation("batch", "one", token, False)
            local._ScannerProcess__run_inline_scan()
        builder.request_rebuild()
        now = sample(total, counts, number=2 if event == "changed_job" else 1, queued=event == "queued")
        if event == "omitted":
            for name, previous in (("a", 880), ("c", 990)):
                leaf = now[name]
                assert leaf["state"] == "queued" and leaf["transferred_size"] == previous
                assert leaf["view"]["percent"] == previous // 10
                assert leaf["downloading_speed"] is None and leaf["eta"] is None
                for field in ("local_present", "local_size", "complete_local_coverage"):
                    assert leaf[field] == seen[name][field]
            assert now["b"]["transferred_size"] == 880
            assert _record(owner, key)["transferred_size"] == total
            assert sample(2900, omitted)["c"]["transferred_size"] == 990
            assert not list((final / "batch").glob("*"))
            assert all((initial / name).is_file() for name in "abc")
            return
        if event in ("zero", "fresh_count"):
            assert [now[n]["transferred_size"] for n in "ac"] == [counts[0], counts[2]]
            if event == "zero":
                assert sample(2900, omitted)["a"]["transferred_size"] != 880
            return
        if event in ("arrival", "arrival_during_move", "replacement", "disappeared"):
            assert local_names() == ({"a", "b"} if event == "disappeared" else {"a", "b", "c"})
            # The active tree can still be selected for this row.
            if scan == "both" and not now["a"]["local_present"]:
                assert now["c"]["transferred_size"] != 990
                active._ScannerProcess__run_inline_scan()
                builder.request_rebuild()
                now = sample(total, counts)
                assert now["a"]["local_present"]
        assert now["a"]["transferred_size"] != 880
        assert now["c"]["transferred_size"] != 990
