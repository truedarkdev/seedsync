"""Check retired regular jobs through the controller's published download snapshots."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import replace
from datetime import datetime
import os
import shutil
import sys
from threading import Event
from unittest.mock import patch

import pytest

from common import Constants
from controller import Controller, candidate_diff
from controller.scan import multi_path_active_scanner
from controller.model_query import render_model_records
from controller.placement_cycle import PlacementCycle
from controller.regular_handoff import deferred_regular_row
from lftp import LftpJobStatus
from model import ModelFile
from tests.unittests.test_controller.test_independent_download_updates import _submit
from tests.unittests.test_controller.test_scan.test_partial_coverage import _denied, _during_local_scan
from tests.unittests.test_controller.test_mixed_folder_handoff import _controller, _drive, _observe, _record


def _running(index, count):
    status = LftpJobStatus(index, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, f"{index}.bin", "")
    status.path_pair_id = "one"
    status.total_transfer_state = LftpJobStatus.TransferState(count, 100, count, 123, 2)
    return status


def _turn(owner, *rows, active=False):
    owner._Controller__lftp.status.return_value = list(rows)
    owner._lftp_status.next_poll_at = None
    if active:
        owner._Controller__active_scan_process._ScannerProcess__run_inline_scan()
    # Exercise full model publication while disjoint transfers change.
    owner._Controller__model_builder.request_rebuild()
    owner.process()


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Linux placement")
@pytest.mark.parametrize("event", [
    "verified", "sidecar", "mtime", "new_job", "counterless", "counterless_sidecar",
    "counterless_missing", "counterless_replacement", "counterless_local_reset", "counterless_stop",
    "counterless_hidden", "counterless_hidden_refresh", "counterless_hidden_wait", "counterless_target_denied",
    "counterless_hidden_reset",
])
def test_inflight_poll_cannot_revive_a_retired_rate_after_moving(tmp_path, event):
    with _controller(tmp_path, tmp_path / "final") as (owner, scan), ExitStack() as stack:
        hidden = event.startswith("counterless_hidden")
        if hidden:
            stack.enter_context(_denied(tmp_path / "final/one/.unreadable"))
        owner._Controller__explicit_staging_path_configured = True
        counterless = event.startswith("counterless")
        job = _running(1, 99)
        job.total_transfer_state = (LftpJobStatus.TransferState(980, 1000, 98, 123, 3) if counterless else
                                    LftpJobStatus.TransferState(999, 1000, 99, 123, 0))
        key = job.file_id
        stage = tmp_path / "one/stage" / job.name
        remote = tmp_path / "one/remote" / job.name
        remote.write_bytes(b"x" * 1000)
        os.utime(remote, (1700000000,) * 2)
        versions = _observe(owner, key)
        scan()
        queued = _submit(owner, Controller.Command.Action.QUEUE, key)
        owner.process()
        assert queued == ["ok"]
        _turn(owner, job)
        shutil.copy2(remote, stage)
        sidecar = stage.with_name(stage.name + ".lftp-pget-status")
        sidecar.write_text("size=1000\n0.pos=870\n")
        scan()
        _turn(owner, job, active=True)
        assert _record(owner, key)["local_size"] == 870
        if hidden:
            progress = owner.scans.evidence().progressive
            assert not owner.scans.reconciled("one") and progress.access_denied("one", job.name)
            observed = owner.scans.observation("local", "one", job.name)
            assert observed is not None and observed.root is owner._Controller__model_builder.get_local_source_root(key)
            assert observed.root.size == 870 and owner.scans.observation("local", "one", ".unreadable") is None
        assert _record(owner, key)["downloading_speed"] == 123
        sidecar.unlink()
        active = owner._Controller__active_scan_process
        builder = owner._Controller__model_builder
        build = builder.build_model

        def finish_scan(*args, **kwargs):
            result = build(*args, **kwargs)
            active._ScannerProcess__run_inline_scan()
            return result

        versions.clear()
        with patch.object(builder, "build_model", finish_scan):
            _turn(owner)
        assert _record(owner, key)["view"]["status"] == "moving"
        if event == "new_job":
            replacement = LftpJobStatus(2, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, job.name, "")
            replacement.path_pair_id = "one"
            replacement.total_transfer_state = LftpJobStatus.TransferState(410, 1000, 41, 456, 9)
            _turn(owner, replacement)
            row = _record(owner, key)
            assert row["view"]["status"] == "downloading" and row["downloading_speed"] == 456
            assert not row["final_move_pending"] and owner._pending_completions.regular.record(key) is None
            return
        if counterless:
            # A full Local build can still select the old sidecar checkpoint
            # after the retired writer's snapshot has been evicted.
            moving = _record(owner, key)
            assert moving["local_size"] == 1000 and moving["transferred_size"] == 980
            assert moving["view"]["percent"] == 100 and not moving["view"]["actions"]
            builder.evict_recent_live_transfer_snapshots_missing_roots(set())
            assert not builder.recent_live_transfer_snapshot_identities({key})
            if event == "counterless_missing":
                stage.unlink()
            if event == "counterless_stop":
                owner._Controller__persist.stopped_file_names.add(key)
            if event == "counterless_replacement":
                original = stage.stat()
                stage.rename(stage.with_suffix(".old"))
                shutil.copy2(remote, stage)
                replaced = stage.stat()
                assert replaced.st_ino != original.st_ino
                assert (replaced.st_size, replaced.st_mtime_ns) == (original.st_size, original.st_mtime_ns)
            if event == "counterless_target_denied":
                stage.unlink()
                stack.enter_context(_denied(stage))
                owner._Controller__local_scan_process.run_loop()
            if event in ("counterless_local_reset", "counterless_hidden_reset"):
                # Active finished before a later Local observation of the reset.
                stage.write_bytes(b"x" * 140)
                owner._Controller__local_scan_process.run_loop()
        if event in ("sidecar", "counterless_sidecar"):
            sidecar.write_text("size=1000\n0.pos=200\n")
        if event == "mtime":
            os.utime(stage, (1700000010,) * 2)
        candidates = []
        prepare = candidate_diff.CandidateDiff.prepare

        def inspect(update, change, previous, current):
            if current is not None and current.file_id == key:
                candidates.append((current.state, current.local_size, current.transferred_size,
                                   update.candidate.evidence.poll.healthy))
            return prepare(update, change, previous, current)

        with patch.object(owner, "_get_lftp_status_snapshot", return_value=None), \
                patch.object(candidate_diff.CandidateDiff, "prepare", inspect):
            if event in ("counterless_hidden_refresh", "counterless_hidden_wait"):
                held = "held" if event == "counterless_hidden_refresh" else job.name
                if held != job.name:
                    (tmp_path / "final/one" / held).mkdir()
                with _during_local_scan(owner._Controller__local_scan_process, held):
                    _turn(owner)
                    assert progress.access_denied("one", job.name)
                    assert owner.scans.observation("local", "one", job.name) is None
                    scope = "one", job.name
                    _, admitted = progress.select_roots({scope})
                    if event == "counterless_hidden_wait":
                        assert scope not in admitted
                    else:
                        assert admitted[scope].size == 1000 and not admitted[scope].status_sidecar_ready
            else:
                _turn(owner, active=not hidden and event not in (
                    "verified", "counterless", "counterless_local_reset", "counterless_target_denied",
                ))
        row = _record(owner, key)
        assert row["downloading_speed"] is None and row["eta"] is None, row
        assert not row["final_move_succeeded"]
        assert stage.exists() is (event != "counterless_missing")
        assert not (tmp_path / "final/one" / job.name).exists()
        if event == "counterless_target_denied":
            assert owner.scans.evidence().progressive.access_denied("one", job.name)
            assert owner.scans.observation("local", "one", job.name) is None
        if event not in ("verified", "counterless", "counterless_hidden", "counterless_hidden_refresh",
                          "counterless_hidden_wait"):
            if event == "counterless_stop":
                assert row["explicitly_stopped"] and row["view"]["status"] == "stopped"
            assert not row["final_move_pending"] and row["view"]["status"] != "moving"
            return
        assert owner._pending_completions.regular.has_proof(key)
        if counterless:
            assert (ModelFile.State.DEFAULT, 870, None, False) in candidates
            assert row["state"] == "downloading" and row["transferred_size"] == 980, row
            assert row["local_size"] == 1000 and row["complete_local_coverage"]
            assert not owner._Controller__persist.downloaded_file_names
        assert row["view"]["status"] == "moving" and row["view"]["percent"] == 100
        assert not row["view"]["actions"]
        _turn(owner, active=True)
        _drive(owner, lambda: _record(owner, key)["view"]["status"] == "downloaded")
        records = [entry.record() for _, _, entry in versions]
        render_model_records({"records": records})
        assert all(record["view"]["status"] in ("moving", "downloaded") for record in records)
        assert all(record["downloading_speed"] is None and record["eta"] is None for record in records)
        assert not stage.exists() and (tmp_path / "final/one" / job.name).read_bytes() == remote.read_bytes()


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Linux placement")
@pytest.mark.parametrize("event", ["full", "partial", "sidecar", "changed", "superseded", "held", "held_sidecar"])
def test_stage_probe_during_build_reaches_first_retired_publication(tmp_path, event):
    with _controller(tmp_path, tmp_path / "final") as (owner, scan):
        owner._Controller__explicit_staging_path_configured = True
        held = event in ("held", "held_sidecar")
        measured = 86 if held else 96 if event == "partial" else 91
        job, peer, successor = [_running(i, measured) for i in range(1, 4)]
        for item in (job, peer, successor):
            source = tmp_path / "one/remote" / item.name
            source.write_bytes(b"x" * 100)
            os.utime(source, (1700000000,) * 2)
        key = job.file_id
        versions = _observe(owner, key)
        scan()
        queued = _submit(owner, Controller.Command.Action.QUEUE, key)
        owner.process()
        assert queued == ["ok"]
        _turn(owner, job, peer)
        source = tmp_path / "one/remote" / job.name
        stage = tmp_path / "one/stage" / job.name
        sidecar = stage.with_name(stage.name + ".lftp-pget-status")
        shutil.copy2(source, stage)
        if event == "partial" or held:
            sidecar.write_text("size=100\n0.pos=88\n")
        _turn(owner, job, peer, active=True)
        assert _record(owner, key)["view"]["percent"] == measured
        if event == "partial" or held:
            sidecar.unlink()
        versions.clear()
        pending = owner._pending_completions.regular
        active = owner._Controller__active_scan_process
        builder = owner._Controller__model_builder
        build = builder.build_model

        entered, release = Event(), Event()
        read = multi_path_active_scanner.read_active_root

        def hold_peer(scanner, name, **kwargs):
            if name == peer.name:
                entered.set()
                assert release.wait(5)
            return read(scanner, name, **kwargs)

        def finish_scan(*args, **kwargs):
            result = build(*args, **kwargs)
            assert pending.requested(pending.record(key))
            if event in ("sidecar", "held_sidecar"):
                sidecar.write_text("size=100\n0.pos=88\n")
            elif event == "changed":
                os.utime(stage, (1700000001,) * 2)
            if held:
                scans.append(worker.submit(active._ScannerProcess__run_inline_scan))
                assert entered.wait(5)
                return result
            active._ScannerProcess__run_inline_scan()
            if event == "superseded":
                sidecar.write_text("size=100\n0.pos=75\n")
                active._ScannerProcess__run_inline_scan()
            return result

        with patch.object(builder, "build_model", finish_scan):
            if held:
                scans = []
                with ThreadPoolExecutor(max_workers=1) as worker, patch.object(
                        multi_path_active_scanner, "read_active_root", hold_peer):
                    try:
                        _turn(owner, peer, successor)
                        assert versions and not active.has_pending_results() and not pending.has_proof(key)
                        assert not owner._peer_links.owns(key) and stage.exists()
                    finally:
                        release.set()
                    scans[0].result(timeout=5)
            else:
                _turn(owner, peer, successor)
        assert versions and active.has_pending_results() and not pending.has_proof(key)
        records = [entry.record() for _, _, entry in versions]
        render_model_records({"records": records})
        ready = event in ("full", "partial", "held")
        for row in records:
            assert row["view"]["status"] == ("moving" if ready else "downloading")
            assert row["view"]["percent"] == (100 if ready else measured)
            assert row["state"] == "downloading" and row["transferred_size"] == measured
            assert row["downloading_speed"] is None and row["eta"] is None
            assert not row["view"]["actions"] and not row["final_move_succeeded"]
        assert _record(owner, successor.file_id)["view"]["status"] == "downloading"
        assert stage.exists() and not (tmp_path / "final/one" / job.name).exists()
        assert not owner._peer_links.owns(key)
        _turn(owner, peer, successor)
        assert pending.has_proof(key) is (event in ("full", "partial", "changed", "held"))
        if ready:
            assert _record(owner, key)["view"]["status"] == "moving"


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Linux placement")
def test_first_fresh_peer_poll_sees_rechecked_stage_after_inflight_turn(tmp_path):
    with _controller(tmp_path, tmp_path / "final") as (owner, scan):
        owner._Controller__explicit_staging_path_configured = True
        job, peer, successor = [_running(i, 96) for i in range(1, 4)]
        for item in (job, peer, successor):
            source = tmp_path / "one/remote" / item.name
            source.write_bytes(b"x" * 100)
            os.utime(source, (1700000000,) * 2)
        key = job.file_id
        scan()
        queued = _submit(owner, Controller.Command.Action.QUEUE, key)
        owner.process()
        assert queued == ["ok"]
        _turn(owner, job, peer)
        source = tmp_path / "one/remote" / job.name
        stage = tmp_path / "one/stage" / job.name
        shutil.copy2(source, stage)
        _turn(owner, job, peer, active=True)
        _turn(owner, peer, successor)
        pending = owner._pending_completions.regular
        assert not pending.has_proof(key)
        with patch.object(owner, "_get_lftp_status_snapshot", return_value=None):
            _turn(owner, peer, successor, active=True)
        assert pending.has_proof(key)
        waiting = _record(owner, key)
        assert waiting["view"]["percent"] == 96 and not waiting["final_move_pending"]
        assert waiting["downloading_speed"] is None and waiting["eta"] is None
        _turn(owner, peer, successor, active=True)
        assert pending.has_proof(key)
        row = _record(owner, key)
        assert row["view"]["status"] == "moving" and row["view"]["percent"] == 100
        assert not row["final_move_succeeded"] and not row["view"]["actions"]
        assert stage.read_bytes() == source.read_bytes() and not (tmp_path / "final/one" / job.name).exists()


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Linux placement")
@pytest.mark.parametrize("partial_scan", [False, True])
def test_retired_writers_leave_progress_before_disjoint_placement(tmp_path, monkeypatch, partial_scan):
    with _controller(tmp_path, tmp_path / "final") as (owner, scan):
        owner._Controller__explicit_staging_path_configured = True
        stage, remote = tmp_path / "one/stage", tmp_path / "one/remote"
        final = tmp_path / "final/one"
        jobs = [_running(i, 79) for i in range(1, 5)]
        keys = [job.file_id for job in jobs]
        for job in jobs:
            source = remote / job.name
            source.write_bytes(bytes([job.id]) * 100)
            os.utime(source, (1700000000,) * 2)
        versions = [_observe(owner, key) for key in keys[:2]]
        scan()
        # The test adapter can report every job but cannot authorize
        # placement next to a peer. The idle turn can admit it normally.
        decisions = []
        inspected = set()

        def check_retirement(previous, candidate, update, authority):
            result = deferred_regular_row(previous, candidate, update, authority)
            if result is None or not result.final_move_pending or candidate.file_id in inspected:
                return result
            _check_conflicts(owner, previous, candidate, update, authority)
            inspected.add(candidate.file_id)
            return result

        monkeypatch.setattr(candidate_diff, "deferred_regular_row", check_retirement)
        before = PlacementCycle.before_publication

        def observe(self, change, file, **kwargs):
            result = before(self, change, file, **kwargs)
            if result and file.file_id in keys[:2]:
                decisions.append((file.file_id, result))
            return result

        monkeypatch.setattr(PlacementCycle, "before_publication", observe)
        replies = _submit(owner, Controller.Command.Action.QUEUE, keys[0])
        owner.process()
        assert replies == ["ok"]
        _turn(owner, *jobs[:2])
        for job in jobs[:2]:
            shutil.copy2(remote / job.name, stage / job.name)
        sidecar = stage / "1.bin.lftp-pget-status"
        if partial_scan:
            sidecar.write_text("size=100\n0.pos=86\n")
        _turn(owner, *jobs[:2], active=True)
        if partial_scan:
            sidecar.unlink()
        for key in keys[:2]:
            row = _record(owner, key)
            assert row["complete_local_coverage"] == (key == keys[1] or not partial_scan)
            assert row["view"]["percent"] == 79
            assert row["downloading_speed"] == 123 and row["eta"] == 2

        _turn(owner, *jobs[1:3])
        first = _record(owner, keys[0])
        assert first["view"]["status"] == "downloading" and first["view"]["percent"] == 79
        assert first["downloading_speed"] is None and first["eta"] is None
        assert not first["view"]["actions"] and not first["final_move_pending"]
        assert not owner._pending_completions.regular.has_proof(keys[0])
        assert _record(owner, keys[1])["downloading_speed"] == 123
        _turn(owner, *jobs[2:], active=True)
        assert _record(owner, keys[1])["downloading_speed"] is None
        for count in (80, 83, 87):
            _turn(owner, _running(3, count), _running(4, count), active=True)
            for key in keys[2:]:
                row = _record(owner, key)
                assert row["view"]["percent"] == count and row["downloading_speed"] == 123
        for key, job, snapshots in zip(keys, jobs, versions):
            assert key in inspected and (key, "completion_authority_missing") in decisions
            assert key in owner._pending_completions
            row = _record(owner, key)
            assert row["view"]["status"] == "moving" and row["view"]["transferred"] == 100
            assert row["state"] == "downloading"
            assert row["final_move_pending"] and not row["final_move_succeeded"]
            assert not row["view"]["actions"] and row["downloading_speed"] is None and row["eta"] is None
            assert (stage / job.name).read_bytes() == (remote / job.name).read_bytes()
            assert not (final / job.name).exists()
            assert all(v == published and entry is not None for v, published, entry in snapshots)
            records = [entry.record() for _, _, entry in snapshots]
            render_model_records({"records": records})
            started = next(i for i, record in enumerate(records) if record["state"] == "downloading")
            assert all(record["state"] == "downloading" for record in records[started:])
            assert all(record["view"]["status"] in ("downloading", "moving") for record in records[started:])
            assert records[-1]["view"] == row["view"]
            summary = snapshots[-1][2].summary.project()
            assert summary.completed == 100 and summary.transferred == 79
            assert summary.visible_state == "moving" and summary.speed is None and summary.eta is None
            assert not owner._Controller__persist.final_move_succeeded_file_names
            assert not owner._Controller__persist.downloaded_file_names
        if partial_scan:
            # A new checkpoint contradicts the Stage receipt. A displayed
            # 100% must never become this replacement's transfer floor.
            (stage / jobs[0].name).write_bytes(b"x" * 30)
            sidecar.write_text("size=100\n0.pos=20\n")
            _turn(owner, *jobs[2:], active=True)
            row = _record(owner, keys[0])
            assert not row["complete_local_coverage"] and not row["final_move_succeeded"]
            assert row["view"]["status"] not in ("moving", "downloaded")
            assert (row["view"]["transferred"] or 0) <= 79
            assert not (final / jobs[0].name).exists()
            return
        _turn(owner, active=True)
        _drive(owner, lambda: all((final / job.name).exists() for job in jobs[:2]))
        for job in jobs[:2]:
            assert (final / job.name).read_bytes() == (remote / job.name).read_bytes()
            assert not (stage / job.name).exists()


def _check_conflicts(owner, previous, candidate, update, authority):
    """Vary one fact inside the same proven publication without changing the live model."""
    key = candidate.file_id
    pending = owner._pending_completions.regular
    assert pending.current(key, authority)
    state = owner._lftp_status
    receipt = state.latest
    rows = update.transfer.rows

    def project(*, source=candidate, evidence=rows, binding=authority):
        refresh = replace(update, transfer=replace(update.transfer, rows=evidence))
        return deferred_regular_row(previous, source, refresh, binding)

    assert project(evidence=replace(rows, epoch=rows.epoch + 1)) is None
    with patch.object(owner, "_Controller__progress_publication_epoch", None):
        assert project() is None
    with patch.object(owner, "_completion_custody", None):
        assert project() is None
    assert project(evidence=replace(rows, intake=rows.intake._replace(source="cached_retry"))) is None
    assert project(evidence=replace(rows, raw_index={key: [_running(7, 5)]})) is None
    assert project(binding=authority._replace(refreshing=True)) is None
    assert project(binding=authority._replace(fences={("one", candidate.name): {1: (1, "pending", None)}})) is None
    current = authority.binding(key, "one")
    assert project(binding=authority._replace(binding=lambda *_: current._replace(
        lifecycle_epoch=current.lifecycle_epoch + 1,
    ))) is None
    for field, value in (("explicitly_stopped", True), ("complete_local_coverage", False), ("remote_size", 101)):
        changed = candidate.detached_snapshot()
        setattr(changed, field, value)
        assert project(source=changed) is None

    with patch.object(state, "expires_at", datetime.min):
        assert project() is None
    with patch.object(state, "latest", replace(receipt)):
        assert project() is None
    for rejected in (replace(receipt, complete=False), replace(receipt, unobserved=(_running(1, 21),))):
        with patch.object(state, "latest", rejected), patch.object(state, "adopted", rejected):
            assert project() is None
    model = owner._Controller__model
    with patch.object(model, "published_file_with_job_identity", return_value=(model.published_file(key), (91, "pget"))):
        assert project() is None
    for name in (candidate.name, candidate.name.upper() + "/child"):
        conflict = LftpJobStatus(77, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, name, "")
        conflict.path_pair_id = "one"
        statuses = [*rows.intake.rows, conflict]
        overlap = replace(receipt, statuses=statuses)
        with patch.object(state, "latest", overlap), patch.object(state, "adopted", overlap), \
                patch.object(state, "rows", statuses):
            assert project(evidence=replace(rows, intake=rows.intake._replace(rows=statuses))) is None
    assert project(binding=authority._replace(session="new-reader")) is None
    with patch.object(update.model_builder, "has_verified_pending_regular_source", return_value=False):
        assert project() is None


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Linux placement")
@pytest.mark.parametrize("event", ["renamed", "during_build", "peers", "peers_wait", "resumable", "replacement"])
def test_last_writer_observation_before_retirement_cannot_release_progress(tmp_path, event):
    with _controller(tmp_path, tmp_path / "final") as (owner, scan):
        owner._Controller__explicit_staging_path_configured = True
        scanner = owner._Controller__active_scanner
        scanner._MultiPathActiveScanner__use_temp_file = True
        for reader in scanner._MultiPathActiveScanner__scanners.values():
            reader.set_lftp_temp_suffix(Constants.LFTP_TEMP_FILE_SUFFIX)
        job = _running(1, 97)
        key = job.file_id
        remote = tmp_path / "one/remote" / job.name
        stage = tmp_path / "one/stage" / job.name
        final = tmp_path / "final/one" / job.name
        temp = stage.with_name(stage.name + Constants.LFTP_TEMP_FILE_SUFFIX)
        sidecar = temp.with_name(temp.name + ".lftp-pget-status")
        remote.write_bytes(b"x" * 100)
        os.utime(remote, (1700000000,) * 2)
        peers = [_running(2, 55), _running(3, 4)] if event in ("peers", "peers_wait") else []
        for peer in peers:
            shutil.copy2(remote, remote.with_name(peer.name))
        versions = _observe(owner, key)
        successor = _observe(owner, peers[-1].file_id) if peers else []
        scan()
        queued = _submit(owner, Controller.Command.Action.QUEUE, key)
        owner.process()
        assert queued == ["ok"]
        _turn(owner, job, *peers[:1])
        shutil.copy2(remote, temp)
        sidecar.write_text("size=100\n0.pos=90\n")
        _turn(owner, job, *peers[:1], active=True)
        assert _record(owner, key)["local_size"] == 90
        assert _record(owner, key)["transferred_size"] == 97
        assert owner._Controller__model.published_file_with_job_identity(key)[1] is None
        versions.clear()
        successor.clear()
        sidecar.write_text("size=100\n0.pos=96\n")
        active = owner._Controller__active_scan_process
        active._ScannerProcess__run_inline_scan()
        assert active.has_pending_results()
        if event in ("renamed", "during_build", "peers", "peers_wait"):
            sidecar.unlink()
            temp.rename(stage)
        owner._Controller__lftp.status.return_value = peers
        owner._lftp_status.next_poll_at = None
        builder = owner._Controller__model_builder
        build = builder.build_model

        def build_then_probe(*args, **kwargs):
            result = build(*args, **kwargs)
            if event in ("during_build", "peers"):
                active._ScannerProcess__run_inline_scan()
            return result

        with patch.object(builder, "build_model", build_then_probe), ExitStack() as stack:
            if peers:
                # The model diff iterates a set. Exercise the order with the
                # successor first instead of relying on the Python hash seed.
                diff = candidate_diff.ModelDiffUtil.diff_models

                def successor_first(*args, **kwargs):
                    return sorted(diff(*args, **kwargs), key=lambda item: item.new_file.file_id == key)

                stack.enter_context(patch.object(candidate_diff.ModelDiffUtil, "diff_models", successor_first))
            owner.process()
        pending = owner._pending_completions.regular
        assert pending.record(key).job == (1, "pget")
        assert owner._Controller__pending_completion_progress.record(key).publication is None
        row = _record(owner, key)
        immediate = event in ("during_build", "peers")
        assert row["local_size"] == (100 if immediate else 96)
        assert row["view"]["status"] == ("moving" if immediate else "downloading"), row
        assert row["transferred_size"] == 97 and not row["view"]["actions"]
        assert row["downloading_speed"] is None and row["eta"] is None
        assert row["final_move_pending"] is immediate and not final.exists()
        if event == "peers":
            assert all(_record(owner, peer.file_id)["view"]["status"] == "downloading" for peer in peers)
            assert stage.exists() and not pending.has_proof(key) and active.has_pending_results()
            assert versions[0][2].summary.project().visible_state == "moving"
            assert versions[0][0] < successor[0][0]
        elif event == "peers_wait":
            assert not pending.has_proof(key) and stage.exists()
            assert all(_record(owner, peer.file_id)["view"]["status"] == "downloading" for peer in peers)
            active._ScannerProcess__run_inline_scan()
            owner._lftp_status.next_poll_at = None
            owner.process()
            assert pending.has_proof(key) and _record(owner, key)["view"]["status"] == "moving"
            assert stage.exists() and not final.exists()
        elif event == "replacement":
            replacement = _running(1, 18)
            replacement.id = 2
            _turn(owner, replacement, active=True)
            assert pending.record(key) is None and not final.exists()
            assert _record(owner, key)["downloading_speed"] == 123
        elif event == "resumable":
            active._ScannerProcess__run_inline_scan()
            owner._lftp_status.next_poll_at = None
            owner.process()
            assert _record(owner, key)["state"] == "default"
            assert not final.exists() and temp.exists()
        else:
            with patch.object(owner, "_get_lftp_status_snapshot", return_value=None):
                _turn(owner, active=True)
            assert stage.exists() and not final.exists()
            _turn(owner)
            _drive(owner, lambda: _record(owner, key)["view"]["status"] == "downloaded")
            records = [entry.record() for _, _, entry in versions]
            render_model_records({"records": records})
            assert records and all(x["view"]["status"] in ("downloading", "moving", "downloaded")
                                   and x["view"]["percent"] >= 97 for x in records)
            assert not stage.exists() and final.read_bytes() == remote.read_bytes()
