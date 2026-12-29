"""Exercise deferred MIRROR publication with a current Local root and two peer writers."""

import os
import shutil
import sys
from contextlib import ExitStack
from unittest.mock import patch

import pytest

from controller import candidate_diff
from controller.model_query import render_model_records
from model import ActiveProgressOverlay, ModelFile
from tests.unittests.test_controller.test_deferred_regular_handoff import _running, _turn
from tests.unittests.test_controller.test_mixed_folder_handoff import _controller, _denied, _observe, _queue, _record
from tests.unittests.test_controller.test_scan.test_partial_coverage import _during_local_scan


_MIRROR_EVENTS = (
    "verified", "held_peer", "not_ready", "wrong_mtime", "sidecar", "missing", "superseded", "invalidated",
    "empty_replacement", "zero_replacement", "refreshing", "different_directory",
)


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Linux placement")
@pytest.mark.parametrize("event,initial", [
    pytest.param(event, initial, id=event if initial == 33 else f"0-{event}")
    for initial in (0, 33) for event in _MIRROR_EVENTS
])
def test_retired_partial_mirror_yields_its_slot_on_first_publication(tmp_path, event, initial):
    with _controller(tmp_path, tmp_path / "final", pair_ids=("one",)) as (owner, scan):
        owner._Controller__explicit_staging_path_configured = True
        stage, remote = tmp_path / "one/stage", tmp_path / "one/remote"
        folder = "folder"
        (remote / folder).mkdir()
        for index in range(3):
            leaf = remote / folder / str(index)
            leaf.write_bytes(bytes([index]) * 100)
            os.utime(leaf, (1700000000,) * 2)
        peers = [_running(2, 60), _running(3, 5)]
        for job in peers:
            (remote / job.name).write_bytes(b"z" * 100)
        key = ModelFile.build_file_id(folder, "one")
        versions = _observe(owner, key)
        with _denied(tmp_path / "final/one/other"):
            _queue(owner, scan, key, folder, 300, 240 if initial else 276)
        (stage / folder).mkdir()
        if initial:
            (stage / folder / "0").write_bytes(b"x" * initial)
        else:
            # Local can see every leaf before any transfer checkpoint exists.
            for index in range(3):
                (stage / folder / str(index)).touch()
        mirror = owner._Controller__lftp.status.return_value[0]
        owner._Controller__lftp.status.return_value = [mirror, peers[0]]
        owner._lftp_status.next_poll_at = None
        scan()
        _turn(owner, mirror, peers[0], active=True)
        percent, measured = (92, 276) if not initial else (89, 267)
        verified = event in ("verified", "held_peer")
        assert owner._Controller__model.publish_active_lftp_root_counters(
            {key: ActiveProgressOverlay(percent, measured, 123, 1)}, {key: (1, "mirror")},
            lambda _: True, owner.transfer_lifecycle.epoch,
        )[1] == "accepted"
        previous = _record(owner, key)
        assert previous["local_present"] and previous["local_size"] == initial
        assert previous["view"]["percent"] == percent
        assert previous["downloading_speed"] == 123 and previous["view"]["actions"] == ["stop"]
        for index in range(3):
            shutil.copy2(remote / folder / str(index), stage / folder / str(index))
        builder = owner._Controller__model_builder
        local = owner._Controller__local_scan_process
        prior = builder.get_local_source_root(key)
        build = builder.build_model

        def finish_scan(*args, **kwargs):
            model = build(*args, **kwargs)
            assert owner._pending_completions.folders.mirror(key)
            if event == "held_peer":
                (stage / "z-peer").write_bytes(b"later")
                readers.enter_context(_during_local_scan(local, "z-peer"))
                return model
            if event == "not_ready":
                readers.enter_context(_during_local_scan(local, folder))
                return model
            if event == "wrong_mtime":
                os.utime(stage / folder / "1", (1700000010,) * 2)
            if event == "sidecar":
                (stage / folder / "1.lftp-pget-status").write_text("size=100\n0.pos=88\n")
            if event == "missing":
                (stage / folder / "2").unlink()
            if event == "different_directory":
                (stage / folder).rename(stage / "different")
                (stage / folder).mkdir()
            local._ScannerProcess__run_inline_scan()
            if event in ("empty_replacement", "zero_replacement", "refreshing"):
                # The earlier complete tree is still queued. A replacement
                # or a later unfinished visit must fence it immediately.
                (stage / folder).rename(stage / "other-folder")
                (stage / folder).mkdir()
                if event == "zero_replacement":
                    for index in range(3):
                        (stage / folder / str(index)).touch()
                if event == "refreshing":
                    readers.enter_context(_during_local_scan(local, folder))
                else:
                    local._ScannerProcess__run_inline_scan()
            if event == "invalidated":
                owner._Controller__progressive_local_scan_state.begin_root_invalidation(
                    "one", folder, local.generation,
                )
            if event == "superseded":
                (stage / folder / "1").unlink()
                local._ScannerProcess__run_inline_scan()
            return model

        versions.clear()
        with ExitStack() as readers:
            with patch.object(builder, "build_model", finish_scan):
                _turn(owner, *peers)
            if event == "held_peer" and not initial:
                page = owner.get_model_page("one", 10, parent_file_id=key)["records"]
                assert len(page) == 3 and all("stop" not in child["view"]["actions"] for child in page)
            if event == "not_ready":
                with patch.object(owner, "_get_lftp_status_snapshot", return_value=None):
                    _turn(owner, *peers)
                _turn(owner, _running(2, 73), _running(3, 17))
                assert _record(owner, peers[0].file_id)["view"]["percent"] == 73
                assert _record(owner, key)["downloading_speed"] is None
        assert versions and builder.get_local_source_root(key) is prior
        assert key in owner._pending_completions
        assert not (tmp_path / "final/one/folder").exists()
        assert not owner._Controller__persist.downloaded_file_names
        assert all(_record(owner, job.file_id)["view"]["status"] == "downloading" for job in peers)
        records = [entry.record() for _, _, entry in versions]
        render_model_records({"records": records})
        for row in records:
            assert row["state"] == "downloading" and row["transferred_size"] == measured
            assert row["downloading_speed"] is None and row["eta"] is None
            assert not row["view"]["actions"] and not row["final_move_succeeded"]
            if verified:
                assert row["view"]["status"] == "moving" and row["view"]["percent"] == 100
            else:
                assert row["view"]["status"] == "downloading" and row["view"]["percent"] == percent
        if verified:
            assert local.has_pending_results()
            _turn(owner, *peers)
            assert builder.get_local_source_root(key) is not prior
            assert _record(owner, key)["view"]["status"] == "moving"


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Linux placement")
@pytest.mark.parametrize("event", ["verified", "wrong_mtime", "replaced", "missing_owner"])
def test_deferred_mirror_requires_newer_verified_local_root(tmp_path, monkeypatch, event):
    _exercise_deferred_mirror(tmp_path, monkeypatch, event)


def _exercise_deferred_mirror(tmp_path, monkeypatch, event, *, trace=None):
    with _controller(tmp_path, tmp_path / "final") as (owner, scan):
        if trace is not None:
            owner._Controller__context.breadcrumb_trace = trace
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
