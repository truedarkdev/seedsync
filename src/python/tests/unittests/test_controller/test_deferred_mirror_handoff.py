"""Exercise deferred MIRROR publication with a current Local root and two peer writers."""

import os
import shutil
import sys

import pytest

from controller import candidate_diff
from controller.model_query import render_model_records
from model import ModelFile
from tests.unittests.test_controller.test_deferred_regular_handoff import _running, _turn
from tests.unittests.test_controller.test_mixed_folder_handoff import _controller, _denied, _observe, _queue, _record


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Linux placement")
@pytest.mark.parametrize("event", ["verified", "wrong_mtime", "replaced", "missing_owner"])
def test_deferred_mirror_requires_newer_verified_local_root(tmp_path, monkeypatch, event):
    with _controller(tmp_path, tmp_path / "final") as (owner, scan):
        owner._Controller__explicit_staging_path_configured = True
        stage, remote = tmp_path / "one/stage", tmp_path / "one/remote"
        final = tmp_path / "final/one"
        folder = "folder"
        (remote / folder).mkdir()
        for index in range(3):
            leaf = remote / folder / str(index)
            leaf.write_bytes(bytes([index]) * 100)
            os.utime(leaf, (1700000000,) * 2)
        peers = [_running(i, 50) for i in (2, 3)]
        for job in peers:
            (remote / job.name).write_bytes(b"z" * 100)
        key = ModelFile.build_file_id(folder, "one")
        versions = _observe(owner, key)
        observed = []
        original = candidate_diff.CandidateDiff._deferred_mirror

        def observe(self, previous, current):
            result = original(self, previous, current)
            if result is not None:
                proof = owner.scans.proof(current, allow_reconciled=True)
                retirement = owner._pending_completions.folders.mirror(key)
                observed.append((retirement.baseline, proof[1:] if proof else None, result.final_move_pending))
            return result

        monkeypatch.setattr(candidate_diff.CandidateDiff, "_deferred_mirror", observe)
        with _denied(final / "other"):
            _queue(owner, scan, key, folder, 300, 240)
            shutil.copytree(remote / folder, stage / folder)
            backend = owner._Controller__lftp
            mirror = backend.status.return_value[0]
            backend.status.return_value = [mirror, peers[0]]
            owner._lftp_status.next_poll_at = None
            scan()
            _turn(owner, mirror, peers[0], active=True)
            row = _record(owner, key)
            assert row["complete_local_coverage"] and row["downloading_speed"] and row["view"]["percent"] == 80
            _turn(owner, *peers)
            waiting = _record(owner, key)
            assert waiting["view"]["status"] == "downloading" and waiting["view"]["percent"] == 80
            assert not waiting["view"]["actions"] and waiting["downloading_speed"] is None and waiting["eta"] is None
            assert observed and not observed[0][2]
            _turn(owner, *peers, active=True)
            assert not _record(owner, key)["final_move_pending"]

            if event == "wrong_mtime":
                for leaf in (stage / folder).iterdir():
                    os.utime(leaf, (1700000010,) * 2)
            elif event == "missing_owner":
                owner._pending_completions.folders.discard(key)
            elif event == "replaced":
                owner._Controller__updater._clear_replaced_pending_completion_floors([mirror])
                assert owner._pending_completions.folders.mirror(key) is None
            scan()
            _turn(owner, *peers, active=True)
            current = _record(owner, key)
            assert current["view"]["actions"] == []
            assert not list((final / folder).glob("*")) and len(list((stage / folder).iterdir())) == 3
            assert not current["final_move_succeeded"] and key in owner._pending_completions
            if event == "verified":
                baseline, proof, moving = observed[-1]
                assert moving and proof[0] == baseline[0] and proof[1] > baseline[1]
                assert current["view"]["status"] == "moving" and current["view"]["percent"] == 100
                assert current["transferred_size"] == 240 and current["child_count"] == 3
            else:
                assert not current["final_move_pending"] and not any(move for _, _, move in observed)
            records = [entry.record() for _, _, entry in versions]
            render_model_records({"records": records})
            assert records[-1]["view"] == current["view"]
            assert not any(row["state"] == "downloaded" for row in records)
