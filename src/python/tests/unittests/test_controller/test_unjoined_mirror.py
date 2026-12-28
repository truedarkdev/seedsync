"""An Active observation cannot stand in for a missing joint scan root."""

import os
import shutil
import sys

import pytest

from controller.model_query import render_model_records
from controller.render_choice import ProgressiveRoots
from model import ModelFile
from tests.unittests.test_controller.test_deferred_regular_handoff import _running
from tests.unittests.test_controller.test_mixed_folder_handoff import _controller, _denied, _observe, _queue, _record
from tests.unittests.test_controller.test_scan.test_partial_coverage import _during_local_scan


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Linux placement")
@pytest.mark.parametrize("event", ["unchanged", "deleted", "replaced", "shorter"])
def test_unjoined_mirror_does_not_lose_remote_when_peer_scans_publish(tmp_path, monkeypatch, event):
    with _controller(tmp_path, tmp_path / "final", pair_ids=("one",)) as (owner, scan):
        owner._Controller__explicit_staging_path_configured = True
        stage, remote = tmp_path / "one/stage", tmp_path / "one/remote"
        name, pair = "folder", "one"
        (remote / name).mkdir()
        for index in range(3):
            leaf = remote / name / str(index)
            leaf.write_bytes(b"a" * 100)
            os.utime(leaf, (1700000000,) * 2)
        peers = [_running(2, 30), _running(3, 25)]
        for job in peers:
            (remote / job.name).write_bytes(b"z" * 100)
        key = ModelFile.build_file_id(name, pair)
        versions = _observe(owner, key)
        backend = owner._Controller__lftp
        builder = owner._Controller__model_builder
        local = owner._Controller__local_scan_process
        other = owner._Controller__remote_scan_process
        active = owner._Controller__active_scan_process
        waves = []
        publish = ProgressiveRoots.publish

        def observe(self, keys, **kwargs):
            result = kwargs["scan_wave"].result
            if (pair, name) in keys:
                joined = {f.name for f in result.local_files + result.remote_files if f.path_pair_id == pair}
                waves.append((joined, key in owner._pending_completions))
            return publish(self, keys, **kwargs)

        monkeypatch.setattr(ProgressiveRoots, "publish", observe)

        def turn(*jobs, read_local=False):
            backend.status.return_value = list(jobs)
            owner._lftp_status.next_poll_at = None
            active._ScannerProcess__run_inline_scan()
            if read_local:
                local._ScannerProcess__run_inline_scan()
            owner.process()

        with _denied(tmp_path / "final/one/other"):
            _queue(owner, scan, key, name, 300, 240)
            (stage / name).mkdir()
            (stage / name / "0").write_bytes(b"a" * 20)
            mirror = backend.status.return_value[0]
            turn(mirror, peers[0])
            for index in range(3):
                shutil.copy2(remote / name / str(index), stage / name / str(index))
            (remote / "aa-hold").mkdir()
            # Remote has visited the numeric peer names, but not the folder.
            with _during_local_scan(other, "aa-hold"):
                for job, size in zip(peers, (17, 9)):
                    (stage / job.name).write_bytes(b"z" * size)
                turn(mirror, peers[0])
                turn(*peers)
                assert _record(owner, key)["remote_present"]
                versions.clear()
                turn(*peers, read_local=True)
                turn(*peers)
                assert ({job.name for job in peers}, True) in waves
                assert builder.get_remote_source_root(key).size == 300
                records = [entry.record() for _, _, entry in versions]
                render_model_records({"records": records})
                for row in [*records, _record(owner, key)]:
                    assert row["remote_present"] and row["remote_size"] == 300
                    assert row["view"]["visible_status"] in ("downloading", "moving")
                    assert not row["view"]["actions"]
                for job in peers:
                    assert _record(owner, job.file_id)["view"]["status"] == "downloading"
            turn(*peers, read_local=True)
        if event == "deleted":
            (remote / name).rename(tmp_path / "withdrawn")
        elif event in ("replaced", "shorter"):
            for leaf in (remote / name).iterdir():
                leaf.write_bytes(b"replacement" * (20 if event == "replaced" else 1))
        owner._lftp_status.next_poll_at = None
        scan()
        if event == "shorter":
            assert builder.get_remote_source_root(key).size == 33
            assert not list((tmp_path / "final/one/folder").glob("*"))
            # A larger stale Stage cannot certify the replacement. Once it
            # disappears, the fresh Remote alone must be shown.
            (stage / name).rename(tmp_path / "old-stage")
            scan()
        current = _record(owner, key)
        assert current["remote_present"] is (event != "deleted")
        assert current["remote_size"] == {"unchanged": 300, "deleted": None, "replaced": 660, "shorter": 33}[event]
