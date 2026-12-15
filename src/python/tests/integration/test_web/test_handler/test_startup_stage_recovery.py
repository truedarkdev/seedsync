"""Exercise startup Stage enumeration through the real scanner and Queue routes."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import errno
import os
from threading import Event, current_thread
import time
from unittest.mock import patch
from urllib.parse import urlencode

import pytest
from webtest import TestApp as WebTestApp

from common import Config
from controller.persist_keys import marker_paths_for_pair
from controller.queue_admission import QueueSubmission
from controller.queue_trace import startup_dispatch_trace
from controller.scan import LocalScanner, MultiPathLocalScanner, ScannerProcess
from controller.scan.intake import current_pair_scan_cohort
from controller.startup_resume import (
    SavedFolderReadResult, SavedFolderRequest, SavedFolderSource, StartupCheckpoint, StartupCheckpointDecision,
    StartupRecovery, StartupRecoveryOwners, classify_startup_checkpoint,
    eligible_saved_folder,
    index_startup_sources,
    plan_startup_checkpoints, safe_recovery_staging_entry, start_startup_stage_listing, verify_folder_stage,
)
from model import ModelFile
from system import SystemFile
from tests.integration.test_web.test_handler import test_controller as web_fixtures
from tests.integration.test_web.test_handler.test_retry_move_finalized_root import _settle_request
from tests.unittests.test_controller.test_private_copy_controller_isolation import _collision_controller, _status
from web import WebAppBuilder
from web.handler.controller import ControllerHandler


def test_startup_plan_binds_lexical_candidates_to_primitive_source_evidence(tmp_path):
    source = SystemFile("file.bin", 12, False, mtime_ns=1_700_000_000_123_456_789)
    source.path_pair_id = "selected"
    peer = SystemFile(source.name, 24, False, mtime_ns=1_800_000_000_000_000_000)
    peer.path_pair_id = "peer"
    saved = SystemFile("saved", 16, True)
    saved.path_pair_id = source.path_pair_id
    saved.add_child(SystemFile("retained.bin", 16, False, mtime_ns=source.mtime_ns))
    legacy = SystemFile("legacy", 16, True)
    legacy.path_pair_id = source.path_pair_id
    legacy.add_child(SystemFile("part.bin", 16, False, mtime_ns=source.mtime_ns))
    peer_saved = SystemFile(saved.name, 16, True)
    peer_saved.path_pair_id = peer.path_pair_id
    peer_saved.add_child(SystemFile("peer.bin", 16, False, mtime_ns=peer.mtime_ns))
    intended = frozenset(marker_paths_for_pair(
        [ModelFile.build_file_id(saved.name, "selected"), '["selected", "legacy"]', "malformed"], "selected",
    ))
    assert intended == {saved.name}
    scopes = StartupRecovery().inspect(("selected", "peer"), [source, peer, saved, legacy, peer_saved])
    indexed = {pair: index_startup_sources(roots, intended if pair == "selected" else set()) for pair, roots in scopes.items()}
    assert indexed["peer"] == {source.name: peer, saved.name: peer_saved, "saved/peer.bin": peer_saved.children[0]}
    assert indexed["selected"] == {
        source.name: source, saved.name: saved, legacy.name: legacy, "legacy/part.bin": legacy.children[0],
    }
    (tmp_path / source.name).write_bytes(b"first bytes")
    (tmp_path / "saved").mkdir()
    (tmp_path / "saved" / "retained.bin").write_bytes(b"kept")
    (tmp_path / "saved" / "retained.bin.lftp-pget-status").write_text("size=16\n0.pos=4\n0.limit=16\n")
    (tmp_path / "legacy").mkdir()
    (tmp_path / "legacy" / "part.bin").write_bytes(b"kept")
    (tmp_path / "legacy" / "part.bin.lftp-pget-status").write_text("size=16\n0.pos=4\n0.limit=16\n")
    permission_checks = []

    def permits_legacy(name, identity):
        permission_checks.append((name, identity))
        return True

    plans = list(plan_startup_checkpoints(
        str(tmp_path), [source.name, saved.name, legacy.name], indexed["selected"], intended,
        safe_recovery_staging_entry, permits_legacy,
        nested_candidates=("saved/retained.bin", "legacy/part.bin"),
    ))
    assert [plan for plan in plans if plan is not None] == [
        StartupCheckpoint(source.name, source.name, False, 12, (12, 1_700_000_000)),
        StartupCheckpoint("legacy/part.bin", "legacy/part.bin", False, 16, (16, 1_700_000_000)),
    ]
    assert permission_checks == [(source.name, (12, 1_700_000_000))]
    assert eligible_saved_folder(saved.name, saved, {"legacy/part.bin"})
    assert not eligible_saved_folder(saved.name, saved, {"SAVED\\retained.bin"})
    assert not eligible_saved_folder(saved.name, source, set())
    assert marker_paths_for_pair([source.name, '["selected", "legacy"]'], None) == {
        source.name, '["selected", "legacy"]',
    }


def test_saved_folder_scan_loss_keeps_binding_but_cannot_authorize_resume():
    original = SystemFile("saved", 16, True)
    source = SavedFolderSource("selected/saved", original.name, original, "/remote", "/stage", "/final", (), "", False)
    admitted = SavedFolderRequest(source, "selected", ("digest", "binding"), ("local", "remote"), 3, 5)
    pending = replace(admitted, scans=None)
    assert admitted.matches_binding(pending)
    assert not admitted.matches(pending)
    assert not admitted.matches_binding(replace(pending, lifecycle_epoch=6))
    assert not admitted.matches_binding(replace(pending, refresh_generation=4))
    replacement = replace(source, source=SystemFile(original.name, 16, True))
    assert not admitted.matches_binding(replace(pending, source=replacement))
    assert admitted.matches_binding(replace(pending, source=replacement, admitted_digest="digest"))
    failed = SavedFolderReadResult(admitted, OSError("read failed"))
    assert failed.proof_for(pending) is None
    assert failed.proof_for(replace(admitted, lifecycle_epoch=6)) is None
    with pytest.raises(OSError, match="read failed"):
        failed.proof_for(admitted)


def test_recovery_checkpoint_applies_stop_and_exact_final_before_admission(tmp_path):
    source = StartupCheckpoint("folder/part.bin", "folder/part.bin", False, 4, (4, 1))
    folder = StartupCheckpoint("folder", "folder", True, 4, None)
    assert source.disposition(str(tmp_path), {"folder"}, {source.target}, downloaded=False) is StartupCheckpointDecision.STOPPED
    assert folder.disposition(str(tmp_path), {source.target}, set(), downloaded=False) is StartupCheckpointDecision.STOPPED
    assert source.disposition(str(tmp_path), {"folder/part.bin/child"}, set(), downloaded=False) is StartupCheckpointDecision.ADMIT
    assert source.disposition(str(tmp_path), set(), {"folder"}, downloaded=False) is StartupCheckpointDecision.OWNED
    final = tmp_path / source.target
    final.parent.mkdir()
    final.write_bytes(b"abc")
    assert source.disposition(str(tmp_path), set(), set(), downloaded=False) is StartupCheckpointDecision.ADMIT
    final.write_bytes(b"abcd")
    assert source.disposition(str(tmp_path), set(), set(), downloaded=False) is StartupCheckpointDecision.SKIP


def test_recovery_owner_keeps_exact_pair_and_ignores_its_own_queue():
    owners = StartupRecoveryOwners()
    selected = ModelFile.build_file_id("folder/leaf.bin", "pair-a")
    other = ModelFile.build_file_id("folder/leaf.bin", "pair-b")
    root = ModelFile.build_file_id("folder", "pair-a")
    owners.admit(selected, "folder/leaf.bin", "pair-a")
    assert owners.conflicts(root, "folder", "pair-a")
    assert not owners.conflicts(selected, "folder/leaf.bin", "pair-a")
    assert not owners.conflicts(other, "folder/leaf.bin", "pair-b")
    owners.admit(other, "folder/leaf.bin", "pair-b")
    owners.retain({selected})
    assert set(owners) == {selected}
    owners.release(selected)
    assert not owners


def test_saved_folder_stage_proof_rejects_late_in_place_checkpoint_change(tmp_path):
    stage = tmp_path / "saved"
    nested = stage / "nested"
    nested.mkdir(parents=True)
    root = SystemFile(stage.name, 16, True)
    directory = SystemFile(nested.name, 16, True)
    root.add_child(directory)
    directory.add_child(SystemFile("part.bin", 16, False, mtime_ns=1_700_000_000_000_000_000))
    (nested / "part.bin").write_bytes(b"first 8 ")
    sidecar = nested / "part.bin.lftp-pget-status"
    sidecar.write_bytes(b"size=16\n0.pos=8\n0.limit=16\n")
    proof = verify_folder_stage(str(stage), root, False)
    assert proof is not None and proof.is_current()
    assert dict(proof.bytes_by_path) == {"nested/part.bin": 8}
    before = sidecar.stat()
    sidecar.write_bytes(b"size=16\n0.pos=x\n0.limit=16\n")
    os.utime(sidecar, ns=(before.st_atime_ns, before.st_mtime_ns))
    assert os.path.samestat(before, sidecar.stat())
    assert sidecar.stat().st_size == before.st_size
    assert not proof.is_current()
    assert verify_folder_stage(str(stage), root, False) is None


@pytest.mark.parametrize("submission,fields", [
    (QueueSubmission.ASYNC_SUBMITTED, ("pending", "pending", "submitted")),
    (QueueSubmission.INLINE_SUBMITTED, ("not_applicable", "pending", "submitted")),
    (QueueSubmission.EXECUTOR_UNAVAILABLE, ("backend_rejection", "not_applicable", "rejected")),
    (QueueSubmission.INLINE_REJECTED, ("backend_rejection", "not_applicable", "rejected")),
    (QueueSubmission.ASYNC_ERROR, ("error", "not_applicable", "rejected")),
    (QueueSubmission.INLINE_ERROR, ("error", "not_applicable", "rejected")),
])
def test_startup_dispatch_trace_preserves_its_distinct_recovery_payload(submission, fields):
    trace = startup_dispatch_trace(submission)
    future, confirmation, result = fields
    expected = {
        "schema": "fractional_mtime_redownload.startup_recovery_queue_dispatch.v2",
        "dispatch_mode": "async_future" if submission.asynchronous else "sync_backend",
    }
    if submission is QueueSubmission.EXECUTOR_UNAVAILABLE:
        expected["outcome"] = "backend_rejection"
    expected.update(future_outcome=future, status_acknowledgement=confirmation, result=result)
    if future == "error":
        expected["reason"] = "backend_error"
    elif submission is QueueSubmission.EXECUTOR_UNAVAILABLE:
        expected["reason"] = "backend_shutting_down"
    assert tuple(trace.items()) == tuple(expected.items())


@pytest.mark.parametrize("control", [
    "resume", "newer_scan", "changed_remote", "read_failure", "user_queue", "nested_resume", "local_unknown",
])
def test_held_startup_stage_read_keeps_peer_queue_and_progress_live(tmp_path, control):
    pair, peer = "pair-a", "pair-b"
    controller, scanners, roots, _, _, _, _, peer_id = _collision_controller(tmp_path, peer)
    stage, remote, final = roots[pair]
    _, peer_remote, _ = roots[peer]
    nested = control == "nested_resume"
    name = "episode/recover.bin" if nested else "recover.bin"
    checkpoint = stage / (name if nested else name + ".lftp")
    for path in (remote / name, checkpoint):
        path.parent.mkdir(parents=True, exist_ok=True)
    (remote / name).write_bytes(b"complete contents")
    checkpoint.write_bytes(b"complete")
    if nested:
        (checkpoint.parent / "recover.bin.lftp-pget-status").write_text(
            "size=17\n0.pos=8\n0.limit=17\n", encoding="ascii",
        )
    original = checkpoint.stat()
    (peer_remote / "next").mkdir()
    (peer_remote / "next" / "payload.bin").write_bytes(b"another download")
    recovery_id = ModelFile.build_file_id(name, pair)
    peer_next = ModelFile.build_file_id("next", peer)
    backend = controller._Controller__lftp
    controller._startup_recovery = StartupRecovery()
    recovered = controller._startup_recovery.recovered
    fixture = web_fixtures.TestControllerHandler()
    fixture.setUp()
    web = WebAppBuilder(fixture.context, controller, fixture.auto_queue_persist, fixture.auth_store)
    web.controller_handler = ControllerHandler(controller, local_path=str(tmp_path))
    wsgi = web.build()
    auth = "Bearer " + fixture.integration_admin_secret
    reading, release = Event(), Event()
    rereading, release_reread = Event(), Event()
    method = "scandir" if nested else "listdir"
    read = getattr(os, method)
    selected_directory = str(checkpoint.parent if nested else stage)
    selected_reads = 0

    def read_stage(path):
        nonlocal selected_reads
        if path == selected_directory:
            selected_reads += 1
            if selected_reads == 1:
                reading.set()
                assert release.wait(5)
                if control == "read_failure":
                    raise OSError(errno.EIO, "fixture Stage listing failed")
            elif control in ("newer_scan", "changed_remote"):
                rereading.set()
                assert release_reread.wait(5)
        return read(path)

    def selected_scan(scope, *sources):
        for scanner in sources:
            scanner.force_scan(scope)
            scanner.run_loop()

    def drive_until(predicate):
        deadline = time.monotonic() + 2
        while not predicate() and time.monotonic() < deadline:
            controller.runtime_turn.run()
            time.sleep(0.005)
        assert predicate()

    def post(name, file_id):
        app = WebTestApp(wsgi, extra_environ={"HTTP_AUTHORIZATION": auth})
        return app.post(f"/server/command/queue/{name}?{urlencode({'file_id': file_id})}", expect_errors=True)

    def show_peer_bytes(transferred):
        backend.status.return_value = [_status(2, peer, transferred)]
        controller._lftp_status.next_poll_at = None
        drive_until(lambda: controller.get_model_root_updates(peer, [peer_id])["records"][0]["transferred_size"] == transferred)

    def a_queue_count():
        return sum(call.args[:1] == (name,) for call in backend.queue.call_args_list)

    try:
        for scanner in scanners:
            scanner.run_init()
        selected_scan(peer, *scanners[1:])
        drive_until(lambda: recovered(peer))
        assert not controller.scans.reconciled(pair)
        with ThreadPoolExecutor(max_workers=1) as processing, ThreadPoolExecutor(max_workers=1) as http:
            assert _settle_request(http.submit(post, "peer", peer_id), controller.runtime_turn.run).status_code == 200
            show_peer_bytes(15)
            selected_scan(pair, *scanners[1:])
            with patch.object(os, method, side_effect=read_stage):
                try:
                    tick = processing.submit(controller.runtime_turn.run)
                    assert reading.wait(2)
                    tick.result(timeout=0.5)
                    assert _settle_request(http.submit(post, "next", peer_next), controller.runtime_turn.run).status_code == 200
                    show_peer_bytes(60)
                    assert not recovered(pair) and a_queue_count() == 0
                    assert os.path.samestat(original, checkpoint.stat())
                    if control in ("newer_scan", "changed_remote"):
                        if control == "changed_remote":
                            (remote / name).rename(remote / "different.bin")
                        selected_scan(pair, scanners[2])
                        controller.runtime_turn.run()
                        release.set()
                        if control == "newer_scan":
                            drive_until(rereading.is_set)
                            assert not recovered(pair) and a_queue_count() == 0
                    elif control == "read_failure":
                        release.set()
                        drive_until(lambda: any("Failed to inspect staging path" in str(call.args[0])
                                                for call in controller.logger.warning.call_args_list))
                        assert not recovered(pair) and a_queue_count() == 0
                        selected_scan(pair, scanners[1])
                    elif control == "user_queue":
                        assert _settle_request(http.submit(post, "recover.bin", recovery_id),
                                               controller.runtime_turn.run).status_code == 200
                        assert a_queue_count() == 1
                    elif control == "local_unknown":
                        scandir = os.scandir

                        def deny_final(path):
                            if os.fspath(path) == str(final):
                                raise PermissionError(errno.EACCES, "fixture Final is unreadable")
                            return scandir(path)

                        with patch.object(os, "scandir", side_effect=deny_final):
                            selected_scan(pair, scanners[1])
                        controller.runtime_turn.run()
                        assert not controller.scans.reconciled(pair)
                        reads = controller._Controller__updater.startup_stage_reads
                        release.set()
                        reads._work[pair].reading[1].result(timeout=2)
                        controller.runtime_turn.run()
                        assert not recovered(pair) and a_queue_count() == 0
                        selected_scan(pair, scanners[1])
                finally:
                    release.set()
                    release_reread.set()
                drive_until(lambda: recovered(pair))
                assert a_queue_count() == (0 if control == "changed_remote" else 1)
                assert (recovery_id in controller._Controller__startup_recovery_owners) is (
                    control not in ("user_queue", "changed_remote")
                )
                assert selected_reads == (2 if control in ("newer_scan", "changed_remote", "read_failure") else 1)
                assert os.path.samestat(original, checkpoint.stat()) and not (final / name).exists()
    finally:
        controller.exit()
        for scanner in scanners:
            scanner.close_queues()
        fixture.doCleanups()
        fixture.tearDown()


def test_held_startup_stage_read_survives_scheduled_local_scan_churn(tmp_path):
    pair, peer = "pair-a", "pair-b"
    controller, scanners, roots, _, _, _, _, _ = _collision_controller(tmp_path, peer)
    active, old_local, old_remote = scanners
    old_local.close_queues()
    old_remote.close_queues()
    settings = Config.Controller()
    settings.interval_ms_local_scan, settings.interval_ms_remote_scan = 100, 10000
    local = ScannerProcess(MultiPathLocalScanner([
        LocalScanner(str(final), False, staging_path=str(stage), path_pair_id=scope)
        for scope, (stage, _, final) in roots.items()
    ]), interval_in_ms=settings.interval_ms_local_scan, verbose=False)
    remote = ScannerProcess(MultiPathLocalScanner([
        LocalScanner(str(source), False, path_pair_id=scope)
        for scope, (_, source, _) in roots.items()
    ]), interval_in_ms=settings.interval_ms_remote_scan, verbose=False)
    controller._Controller__local_scan_process = local
    controller._Controller__remote_scan_process = remote
    controller._startup_recovery = StartupRecovery()
    stage, source, final = roots[pair]
    name = "episode/part.bin"
    payload = stage / name
    sidecar = payload.with_name("part.bin.lftp-pget-status")
    for path in (payload, source / name):
        path.parent.mkdir()
    payload.write_bytes(b"complete")
    sidecar.write_text("size=17\n0.pos=8\n0.limit=17\n", encoding="ascii")
    (source / name).write_bytes(b"complete contents")
    original = payload.stat()
    reading, release = Event(), Event()
    reads = 0
    scandir = os.scandir

    def held_stage(path):
        nonlocal reads
        if path == str(payload.parent) and current_thread().name == "SeedSyncStartupStage":
            reads += 1
            reading.set()
            assert release.wait(5)
        return scandir(path)

    def drive_until(predicate):
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            controller.runtime_turn.run()
            if predicate():
                return
            time.sleep(0.005)
        pytest.fail("Expected startup authority transition was not observed")

    def current_local_token():
        token = controller._Controller__progressive_local_scan_state.completed_pair_token(pair)
        return token if current_pair_scan_cohort(local, pair, token) is not None else None

    try:
        with patch.object(os, "scandir", side_effect=held_stage):
            local.start()
            remote.start()
            drive_until(lambda: reading.is_set() and current_local_token() is not None)
            local_generation = current_local_token()[1]
            remote_state = controller._Controller__progressive_remote_scan_state
            remote_token = remote_state.completed_pair_token(pair)

            def newer_local_completion():
                token = current_local_token()
                return token is not None and token[1] >= local_generation + 2 and controller.scans.reconciled(pair)

            drive_until(newer_local_completion)
            assert remote_token is not None and remote_state.completed_pair_token(pair) == remote_token
            assert current_pair_scan_cohort(remote, pair, remote_token) is not None
            backend = controller._Controller__lftp
            backend.queue.assert_not_called()
            release.set()
            drive_until(lambda: controller._startup_recovery.recovered(pair))
            assert local.is_alive() and reads == 1
            backend.queue.assert_called_once()
            assert backend.queue.call_args.args[:2] == (name, False)
            assert os.path.samestat(original, payload.stat()) and not (final / name).exists()
    finally:
        release.set()
        for scanner in (local, remote):
            scanner.terminate()
            scanner.join(2)
        controller.exit()
        for scanner in (active, local, remote):
            scanner.close_queues()


def test_startup_stage_inventory_rejects_replaced_directory(tmp_path):
    stage, previous = (tmp_path / name for name in ("stage", "previous"))
    stage.mkdir()
    (stage / "part.lftp").write_bytes(b"first checkpoint")
    ready = Event()
    listing = start_startup_stage_listing(str(stage), ready.set).result(timeout=2)
    assert ready.wait(2)
    assert listing.current_entries(str(stage)) == ["part.lftp"]

    stage.rename(previous)
    stage.mkdir()
    (stage / "part.lftp").write_bytes(b"unrelated checkpoint")
    with pytest.raises(OSError) as replaced:
        listing.current_entries(str(stage))
    assert replaced.value.errno == errno.EAGAIN
    assert (previous / "part.lftp").read_bytes() == b"first checkpoint"
    assert (stage / "part.lftp").read_bytes() == b"unrelated checkpoint"


def test_startup_stage_inventory_skips_saved_folder_and_lists_sidecar_hints(tmp_path):
    for name in ("saved", "incoming"):
        directory = tmp_path / name
        directory.mkdir()
        (directory / "part.bin").write_bytes(b"checkpoint")
        (directory / "part.bin.lftp-pget-status").write_text("unvalidated sidecar", encoding="ascii")
        (directory / "unrelated.bin").write_bytes(b"unrelated")
    listing = start_startup_stage_listing(str(tmp_path), lambda: None, frozenset({"saved"})).result(timeout=2)
    assert set(listing.names) == {"saved", "incoming"}
    assert listing.nested_candidates == ("incoming/part.bin",)


@pytest.mark.parametrize("shape", ["late_checkpoint", "malformed_sidecar", "missing_payload", "ambiguous_suffix"])
def test_prepared_nested_stage_recovery_rechecks_checkpoint_authority(tmp_path, shape):
    pair, peer = "pair-a", "pair-b"
    controller, scanners, roots, _, _, _, _, _ = _collision_controller(tmp_path, peer)
    stage, remote, final = roots[pair]
    stem = "episode/part.bin"
    payload_name = stem + ".lftp" if shape == "ambiguous_suffix" else stem
    payload = stage / payload_name
    sidecar = payload.with_name(payload.name + ".lftp-pget-status")
    data = b"checkpoint data!"
    partial = data[:4]
    for path in (remote / stem, payload):
        path.parent.mkdir()
    (remote / stem).write_bytes(data)
    if shape == "late_checkpoint":
        # A literal remote suffix makes this staged sibling eligible for MIRROR.
        for root in (remote, stage):
            (root / "episode/literal.lftp").write_bytes(b"mirror entry")
    elif shape == "ambiguous_suffix":
        (remote / payload_name).write_bytes(data)
    if shape != "late_checkpoint":
        payload.write_bytes(partial)
        status_text = "malformed" if shape == "malformed_sidecar" else "size=16\n0.pos=4\n0.limit=16\n"
        sidecar.write_text(status_text, encoding="ascii")
    backend = controller._Controller__lftp
    recovery_id = ModelFile.build_file_id(stem, pair)
    controller._Controller__persist.resume_source_identities[recovery_id] = (
        len(data), (remote / stem).stat().st_mtime_ns // 1_000_000_000,
    )

    try:
        for scanner in scanners:
            scanner.run_init()
            scanner.run_loop()
        controller.runtime_turn.run()
        assert controller.scans.reconciled(pair)
        builder = controller._Controller__model_builder
        sources = [root for root in builder.remote_source_roots_snapshot() if root.path_pair_id == pair]
        folder = builder.get_remote_source_root(ModelFile.build_file_id("episode", pair))
        assert folder is not None
        listing = start_startup_stage_listing(str(stage), lambda: None).result(timeout=2)
        assert (payload_name in listing.nested_candidates) is (shape != "late_checkpoint")
        if shape == "late_checkpoint":
            source_index = {"episode": folder, **{"episode/" + leaf.name: leaf for leaf in folder.iter_children()}}
            mirror = classify_startup_checkpoint(
                str(stage), "episode", entries=set(listing.names), remote=source_index, nested_roots=set(),
                safe_entry=safe_recovery_staging_entry, permits_legacy=lambda *_: False,
            )
            assert mirror is not None and mirror.is_dir
            payload.write_bytes(partial)
            sidecar.write_text("size=16\n0.pos=4\n0.limit=16\n", encoding="ascii")
        elif shape == "missing_payload":
            payload.rename(payload.with_name("previous.bin"))

        assert listing.current_entries(str(stage)) == list(listing.names)
        controller._Controller__recover_interrupted_downloads(
            sources, path_pair_ids={pair}, stage_listings={pair: listing},
        )
        backend.queue.assert_not_called()
        assert recovery_id not in controller._Controller__pending_queues._pending
        if shape == "late_checkpoint":
            assert not controller._startup_recovery.recovered(pair)
            refreshed = start_startup_stage_listing(str(stage), lambda: None).result(timeout=2)
            controller._Controller__recover_interrupted_downloads(
                sources, path_pair_ids={pair}, stage_listings={pair: refreshed},
            )
            backend.queue.assert_called_once()
            assert backend.queue.call_args.args[:2] == (stem, False)
        assert sidecar.is_file() and not (final / stem).exists()
        if shape == "missing_payload":
            assert not payload.exists()
            assert payload.with_name("previous.bin").read_bytes() == partial
        else:
            assert payload.read_bytes() == partial
    finally:
        controller.exit()
        for scanner in scanners:
            scanner.close_queues()
