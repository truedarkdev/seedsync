"""An earlier mirror retirement can first become publishable when another job starts."""

import shutil
import sys
from itertools import permutations
from unittest.mock import patch

import pytest

from controller import Controller
from controller.candidate_diff import CandidateDiff
from controller.model_query import render_model_records
from lftp import LftpJobStatus
from model import ModelDiffUtil, VersionOnlyModelListener
from tests.unittests.test_controller.test_default_mirror_handoff import _default_mirror_controller
from tests.unittests.test_controller.test_deferred_regular_handoff import _record, _running
from tests.unittests.test_controller.test_independent_download_updates import _drive, _submit


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Stage identity")
@pytest.mark.parametrize("event,order", [
    *(pytest.param("verified", "".join(order), id="".join(order)) for order in permutations("ABC")),
    pytest.param("revoked", "BCA", id="revoked_before_preparation"),
    *(pytest.param(event, "CBA", id=event) for event in (
        "pending_only", "session_changed", "overlap", "unaccepted_local", "no_start", "still_queued",
    )),
])
def test_pending_mirror_slot_order(tmp_path, event, order):
    with _default_mirror_controller(tmp_path) as (owner, remote, stage, final, active, local, sources, poll, _):
        model = owner._Controller__model
        mirror = LftpJobStatus(1, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "folder", "")
        mirror.path_pair_id = "one"
        mirror.total_transfer_state = LftpJobStatus.TransferState(95, 100, 95, 20, 1)
        mirror.add_active_file_transfer_state("leaf", mirror.total_transfer_state)
        peer, successor = _running(2, 1), _running(3, 0)
        keys = [job.file_id for job in (mirror, peer, successor)]
        (remote / mirror.name).mkdir()
        (remote / mirror.name / "leaf").write_bytes(b"x" * 100)
        for job in peer, successor:
            (remote / job.name).write_bytes(b"y" * 100)
        for scanner in active, local, sources:
            scanner._ScannerProcess__run_inline_scan()
        poll([])
        poll([mirror])
        shutil.copytree(remote / mirror.name, stage / mirror.name)
        poll([peer])
        pending = owner._pending_completions
        retired = pending.folders.mirror(mirror.file_id)
        assert retired is not None
        (stage / (peer.name + ".lftp")).write_bytes(b"y" * 100)
        (stage / (peer.name + ".lftp.lftp-pget-status")).write_text("size=100\n0.pos=2\n")
        active._ScannerProcess__run_inline_scan()
        with patch.object(owner._Controller__lftp, "queue", return_value=True) as launch:
            reply = _submit(owner, Controller.Command.Action.QUEUE, successor.file_id)
            with patch.object(owner, "_get_lftp_status_snapshot", return_value=None):
                _drive(owner, lambda: reply)
            assert reply == ["ok"]
            launch.assert_called_once()
        local._ScannerProcess__run_inline_scan()
        if event != "unaccepted_local":
            # Drain Local before the new census. Neither half alone can retire the display.
            with patch.object(owner, "_get_lftp_status_snapshot", return_value=None):
                owner.process()

        def states():
            snapshot = model.downloads
            return tuple(snapshot.lookup("one", key).summary.project().visible_state for key in keys)

        assert states() == ("downloading", "downloading", "queued")
        assert _record(owner, mirror.file_id)["view"]["percent"] == 95
        versions, visited = [], []

        class Reader(VersionOnlyModelListener):
            def model_version_published(self, scope, version, pair, file_id):
                versions.append((version, states(), model.downloads.lookup("one", mirror.file_id)))
                if event == "revoked" and visited == ["B"] and file_id == peer.file_id:
                    pending.folders.discard(mirror.file_id)

        model.add_listener(Reader())
        rows = [_running(2, 17), successor]
        if event == "pending_only":
            pending.folders.discard(mirror.file_id)
            assert mirror.file_id in pending
        elif event == "session_changed":
            pending.folders._mirrors[mirror.file_id] = retired._replace(baseline=("old", 0))
        elif event == "overlap":
            child = LftpJobStatus(4, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "folder/leaf", "")
            child.path_pair_id = "one"
            rows.append(child)
        elif event == "no_start":
            rows.pop()
        elif event == "still_queued":
            rows[-1] = LftpJobStatus(3, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, successor.name, "")
            rows[-1].path_pair_id = "one"

        labels = dict(zip(keys, "ABC"))
        compare, prepare = ModelDiffUtil.diff_models, CandidateDiff.prepare

        def ordered(*args, **kwargs):
            changes = compare(*args, **kwargs)
            return sorted(changes, key=lambda diff: order.index(labels[diff.new_file.file_id]))

        def record(changes, change, old, new):
            assert changes.candidate.transfer.evictions is None
            visited.append(labels[new.file_id])
            return prepare(changes, change, old, new)

        with patch.object(ModelDiffUtil, "diff_models", ordered), patch.object(CandidateDiff, "prepare", record):
            poll(rows)
        assert versions
        assert [v for v, *_ in versions] == list(range(versions[0][0], versions[-1][0] + 1))
        for _, status, entry in versions:
            row = entry.record()
            render_model_records({"records": [row]})
            assert row["view"]["visible_status"] == status[0]
            assert row["view"]["percent"] == (100 if status[0] == "moving" else 95)
            assert row["transferred_size"] == 95
        assert not (final / mirror.name).exists()
        assert _record(owner, peer.file_id)["transferred_size"] == 17
        if event == "verified":
            assert sorted(visited) == list("ABC")
            assert all(status.count("downloading") <= 2 for _, status, _ in versions)
            assert visited.index("A") < visited.index("C")
            assert "".join(visited).replace("A", "") == order.replace("A", "")
            assert states() == ("moving", "downloading", "downloading")
        elif event in ("no_start", "still_queued"):
            assert visited.index("B") < visited.index("A")
            assert states()[0] == "moving"
        elif event == "revoked":
            assert visited == list("BAC")
            assert pending.folders.mirror(mirror.file_id) is None
            assert all(status[0] == "downloading" for _, status, _ in versions)
        else:
            assert visited == list(order)
            assert all(status[0] == "downloading" for _, status, _ in versions)
            assert states()[2] == "downloading"
            assert _record(owner, mirror.file_id)["view"]["percent"] == 95
