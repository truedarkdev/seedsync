"""Exercise the normal Retry Move of an already-finalized, stopped folder."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager, nullcontext
from dataclasses import replace
from datetime import datetime, timedelta
import errno
from functools import partial
import hashlib
import os
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory
from threading import Event, RLock, Thread, get_ident
import time
from types import SimpleNamespace
from urllib.parse import urlencode
from unittest.mock import Mock, patch

import pytest

from common.path_pair import PathPair
from controller import placement_publication
from controller import Controller, retirement_journal
from controller import controller as controller_module
from controller.controller_persist import ControllerPersist
from controller.model_updater import _PendingCompletionPublication
from controller.move_copy_ownership import MoveCopyAttempt
from controller.native_child_placement import NativeChildStep
from controller.scan import LocalScanner, MultiPathActiveScanner, MultiPathLocalScanner, ScannerProcess
from lftp import Lftp, LftpJobStatus
from model import Model, ModelFile
from model.model import ActiveProgressOverlay
from tests.integration.test_web.test_handler import test_controller as controller_tests
from tests.pending_completion_fixture import seed_completion_progress
from web.handler.controller import ControllerHandler


def _settle_request(request, turn):
    deadline = time.monotonic() + 2
    while not request.done() and time.monotonic() < deadline:
        turn()
        time.sleep(0.005)
    return request.result(timeout=1)


@pytest.mark.skipif(os.name != "posix", reason="needs Linux no-follow directory inspection")
@pytest.mark.parametrize("case", [
    "empty-scaffold", "absent-scaffold", "expired-idle", "expired-unknown", "lost-census",
    "pending-child", "owner-during-inspection", "unrelated-owner", "staged-payload", "staged-link", "unknown-dir", "sidecar",
    "verified-staged", "mismatched-staged", "expired-command", "inspection-bound",
    "missing-final", "stale-final", "unreconciled-source", "held-native-proof", "held-native-payload",
    "held-native-payload-artifact-proof", "held-native-payload-late-artifact",
    "held-native-payload-copy-mount-guard-same-pair",
    "held-native-payload-copy-mount-guard-cross-pair",
    "held-native-payload-copy-stage-digest-same-pair",
    "held-native-payload-copy-stage-digest-cross-pair",
    "held-native-payload-copy-stage-digest-changed-before",
    "held-native-payload-copy-stage-digest-changed-after",
    "held-native-payload-copy-stage-digest-stop",
    "held-native-payload-copy-stage-digest-refresh",
    "held-native-payload-copy-stage-digest-busy",
    "held-native-payload-copy-stage-digest-mount-during-proof",
    "held-native-payload-copy-stage-digest-parent-during-proof",
    "held-native-payload-copy-mount-guard-late-mount",
    "held-native-payload-copy-mount-guard-late-root-mount",
    "held-native-payload-copy-mount-guard-stop",
    "held-native-payload-same-mount-same-pair", "held-native-payload-same-mount-cross-pair",
    "held-native-payload-same-mount-late-artifact", "held-native-payload-same-mount-late-final",
    "held-native-payload-same-mount-stop", "held-native-payload-same-mount-fallback",
    "held-native-payload-same-mount-fallback-status-pending",
    "held-native-payload-same-mount-fallback-status-overlap",
    "held-native-payload-same-mount-fallback-status-failed",
    "held-native-payload-same-mount-fallback-temp", "held-native-payload-same-mount-status-sidecar",
    "held-native-payload-same-mount-late-leaf", "held-native-payload-same-mount-manifest-limit",
    "held-native-payload-same-mount-fallback-unresolved",
    "held-native-payload-same-mount-fallback-sync-retry",
    "held-native-payload-same-mount-fallback-sync-same-pair",
    "held-native-payload-same-mount-fallback-sync-cross-pair",
    "held-native-payload-same-mount-fallback-sync-stop",
    "held-native-payload-same-mount-fallback-stage-proof-same-pair",
    "held-native-payload-same-mount-fallback-stage-proof-cross-pair",
    "held-native-payload-same-mount-fallback-worker-proof-same-pair",
    "held-native-payload-same-mount-fallback-worker-proof-cross-pair",
    "held-native-payload-same-mount-fallback-submount",
    "held-native-payload-same-mount-fallback-manifest-limit",
    "held-native-payload-same-mount-fallback-final-proof-same-pair",
    "held-native-payload-same-mount-fallback-final-proof-cross-pair",
    "held-native-payload-same-mount-fallback-final-proof-sync-same-pair",
    "held-native-payload-same-mount-fallback-final-proof-sync-cross-pair",
    "held-native-payload-same-mount-fallback-final-proof-stop",
    "held-native-payload-same-mount-fallback-final-proof-refresh",
    "held-native-payload-same-mount-fallback-final-proof-timeout",
    "held-native-payload-same-mount-fallback-intent-sync-stop",
    "held-native-payload-same-mount-fallback-owned-error",
    "held-native-payload-same-mount-refresh",
    "held-native-payload-same-mount-final-proof", "held-native-payload-same-mount-final-proof-cross-pair",
    "held-native-payload-same-mount-final-proof-binding", "held-native-payload-same-mount-final-proof-binding-cross-pair",
    "held-native-payload-same-mount-final-proof-retirement",
    "held-native-payload-same-mount-final-proof-retirement-cross-pair",
    "held-native-payload-same-mount-final-proof-retirement-stop",
    "held-native-payload-same-mount-final-proof-retirement-changed",
    "held-native-payload-same-mount-final-proof-retirement-refresh",
    "held-native-payload-same-mount-final-proof-retirement-endpoint",
    "held-native-payload-same-mount-final-proof-retirement-error",
    "held-native-payload-same-mount-final-proof-retirement-active-scan",
    "held-native-payload-same-mount-final-proof-retirement-active-scan-cross-pair",
    "held-native-payload-same-mount-final-proof-retirement-active-scan-error",
    "held-native-payload-same-mount-final-proof-retirement-local-scan",
    "held-native-payload-same-mount-final-proof-retirement-local-scan-cross-pair",
    "held-native-payload-same-mount-final-proof-retirement-post-handoff",
    "held-native-payload-same-mount-final-proof-retirement-post-handoff-cross-pair",
    "held-native-payload-same-mount-final-proof-retirement-effects-submission",
    "held-native-payload-same-mount-final-proof-retirement-handoff-sync-retry",
    "held-native-payload-same-mount-final-proof-retirement-post-handoff-changed",
    "held-native-payload-same-mount-final-proof-retirement-final-local",
    "held-native-payload-same-mount-final-proof-retirement-final-local-cross-pair",
    "held-native-payload-same-mount-final-proof-retirement-handoff-changed",
    "held-native-payload-same-mount-final-proof-retirement-handoff-stop",
    "held-native-payload-same-mount-final-proof-retirement-handoff-refresh",
    "held-native-payload-same-mount-final-proof-retirement-final-local-retry",
    "held-native-payload-same-mount-final-proof-retirement-native-commit",
    "held-native-payload-same-mount-final-proof-retirement-native-commit-cross-pair",
    "held-native-payload-same-mount-final-proof-retirement-native-commit-changed",
    "held-native-payload-same-mount-final-proof-retirement-native-commit-busy",
    "held-native-payload-same-mount-final-proof-retirement-native-commit-busy-stale",
    "held-native-payload-same-mount-final-proof-retirement-native-commit-stop",
    "held-native-payload-same-mount-final-proof-retirement-native-commit-refresh",
    "held-native-payload-same-mount-final-proof-retirement-native-commit-admission-changed",
    "held-native-payload-same-mount-intent-sync", "held-native-payload-same-mount-intent-sync-cross-pair",
    "held-native-payload-same-mount-intent-sync-stop", "held-native-payload-same-mount-intent-sync-refresh",
    "held-native-payload-manifest", "held-native-payload-manifest-stage-retry", "held-native-payload-manifest-stop",
    "held-native-payload-final-sync", "held-native-payload-final-sync-stop",
    "held-native-payload-final-sync-replaced", "held-native-payload-final-sync-rewritten",
    "held-native-payload-final-sync-error", "held-native-payload-final-sync-shutdown",
    "held-native-payload-final-sync-stage-artifact",
    "held-native-payload-final-tree", "held-native-payload-final-tree-stop",
    "held-native-payload-final-tree-rewritten", "held-native-payload-final-tree-error",
    "held-native-payload-final-tree-shutdown", "held-native-payload-final-tree-after-proof",
    "held-native-payload-final-tree-stage-witnesses",
    "held-native-payload-final-tree-no-legacy-claims",
    "held-native-payload-retirement-same-pair",
    "held-native-payload-retirement-cross-pair",
    "held-native-payload-retirement-stop-before",
    "held-native-payload-retirement-refresh-before",
    "held-native-payload-retirement-admitted-same-pair",
    "held-native-payload-retirement-admitted-cross-pair",
    "held-native-payload-retirement-admitted-claim-sync",
    "held-native-payload-retirement-admitted-stop-after",
    "held-native-payload-manifest-late-final", "held-native-payload-manifest-replaced-scratch",
    "held-native-payload-manifest-fallback", "held-native-payload-manifest-fallback-mismatched-receipt",
    "held-native-payload-manifest-fallback-foreign-final", "held-native-payload-manifest-atomic-mismatched-receipt",
    "held-native-payload-stop", "held-native-payload-replaced-source", "held-native-payload-late-final",
    "held-native-payload-copy-failure", "held-native-payload-shutdown", "held-native-payload-path-alias",
    "held-native-payload-admitted-long", "held-native-payload-remote-changed",
    "stop-after-proof", "refresh-after-proof", "stage-replaced-after-proof", "deadline-while-held", "shutdown-while-held",
    "peer-stage-alias-stage", "peer-stage-alias-final", "peer-final-alias-stage", "peer-final-alias-final",
])
def test_normal_retry_move_clears_only_proven_stale_folder_marker(case, crash_persist_path=None):
    fixture = controller_tests.TestControllerHandler()
    fixture.setUp()
    try:
        controller, _, app = fixture._build_real_authority_controller_composition()
        del controller.get_model_file_command_identities
        del controller.get_model_summary
        controller._Controller__model = Model()
        controller._Controller__model_lock = RLock()
        builder = controller._Controller__model_builder
        builder.set_base_logger(controller.logger)
        updater = controller._Controller__updater
        pair = "pair-a"
        name = "Already finalized"
        file_id = ModelFile.build_file_id(name, pair)
        sibling_id = ModelFile.build_file_id("Held sibling", pair)
        child_id = ModelFile.build_file_id(name + "/volume/one.bin", pair)
        final_root = Path(fixture.temp_dir) / "finalized-root"
        remote_root = Path(fixture.temp_dir) / "source-root"
        stage_root = final_root / "incomplete" if case == "held-native-proof" else Path(fixture.temp_dir) / "stage-root"
        held_payload = case.startswith("held-native-payload")
        same_mount = case.startswith("held-native-payload-same-mount-")
        same_mount_stop = case in ("held-native-payload-same-mount-stop",
                                   "held-native-payload-same-mount-fallback-sync-stop")
        same_mount_refresh = case == "held-native-payload-same-mount-refresh"
        fallback_final_proof = case.startswith("held-native-payload-same-mount-fallback-final-proof-")
        fallback_final_sync = fallback_final_proof and "-proof-sync-" in case
        fallback_proof_stop = fallback_final_proof and case.endswith("-stop")
        fallback_proof_refresh = fallback_final_proof and case.endswith("-refresh")
        fallback_proof_timeout = fallback_final_proof and case.endswith("-timeout")
        fallback_intent_stop = case.endswith("-fallback-intent-sync-stop")
        directory_final_proof = fallback_final_proof or case.startswith("held-native-payload-same-mount-final-proof")
        directory_recovery_binding = case.startswith("held-native-payload-same-mount-final-proof-binding")
        resume_retirement = case.startswith("held-native-payload-same-mount-final-proof-retirement")
        resume_native_commit = resume_retirement and "-native-commit" in case
        native_commit_busy = resume_native_commit and case.endswith("-busy")
        native_commit_busy_stale = resume_native_commit and case.endswith("-busy-stale")
        native_commit_stop = resume_native_commit and case.endswith("-stop")
        native_commit_admission = resume_native_commit and "native-commit-admission" in case
        handoff_stop = resume_retirement and case.endswith("-retirement-handoff-stop")
        handoff_refresh = resume_retirement and case.endswith("-retirement-handoff-refresh")
        handoff_superseded = handoff_stop or handoff_refresh
        resume_stop = resume_retirement and not (resume_native_commit or handoff_stop) and case.endswith("-stop")
        changed_handoff = resume_retirement and case.endswith("-retirement-handoff-changed")
        reject_effects = resume_retirement and case.endswith("-effects-submission")
        retry_handoff_sync = resume_retirement and case.endswith("-handoff-sync-retry")
        hold_before_handoff = changed_handoff or handoff_superseded or reject_effects or retry_handoff_sync
        resume_changed = resume_retirement and not (changed_handoff or "-post-handoff" in case) and case.endswith("-changed")
        resume_refresh = resume_retirement and not handoff_refresh and case.endswith("-refresh")
        resume_endpoint = resume_retirement and case.endswith("-endpoint")
        resume_active_scan = resume_retirement and "-active-scan" in case
        resume_local_scan = resume_retirement and "-local-scan" in case
        post_handoff = resume_retirement and "-post-handoff" in case
        changed_post_handoff = post_handoff and case.endswith("-changed")
        final_local = resume_retirement and "-final-local" in case
        local_scan_retry = final_local and case.endswith("-retry")
        terminal_scan = resume_active_scan or resume_local_scan or post_handoff or final_local or hold_before_handoff
        handed_off = terminal_scan and not (hold_before_handoff or resume_local_scan)
        reply_pending_during_handoff = post_handoff or hold_before_handoff or resume_local_scan
        resume_error = resume_retirement and not resume_active_scan and case.endswith("-error")
        active_scan_error = resume_active_scan and case.endswith("-error")
        resume_unconfirmed = (resume_changed or resume_refresh or resume_endpoint
                              or native_commit_stop or native_commit_busy_stale)
        directory_intent_sync = fallback_intent_stop or case.startswith("held-native-payload-same-mount-intent-sync")
        intent_stop = directory_intent_sync and case.endswith("-stop")
        intent_refresh = directory_intent_sync and case.endswith("-refresh")
        same_mount_status = case == "held-native-payload-same-mount-status-sidecar"
        same_mount_late_leaf = case == "held-native-payload-same-mount-late-leaf"
        same_mount_limit = same_mount and case.endswith("-manifest-limit")
        same_mount_fallback = same_mount and "-fallback" in case
        unresolved_fallback = case == "held-native-payload-same-mount-fallback-unresolved"
        fallback_sync_retry = case == "held-native-payload-same-mount-fallback-sync-retry"
        held_fallback_sync = case.startswith("held-native-payload-same-mount-fallback-sync-") and not fallback_sync_retry
        fallback_stage_proof = case.startswith("held-native-payload-same-mount-fallback-stage-proof-")
        fallback_worker_proof = case.startswith("held-native-payload-same-mount-fallback-worker-proof-")
        fallback_submount = case.endswith("-fallback-submount")
        fallback_owned_error = case.endswith("-fallback-owned-error")
        fallback_status_pending = "-fallback-status-" in case
        fallback_status_overlap = case.endswith("-fallback-status-overlap")
        fallback_status_failed = case.endswith("-fallback-status-failed")
        fallback_status_rejected = fallback_status_overlap or fallback_status_failed
        fallback_to_copy = held_fallback_sync or unresolved_fallback or fallback_worker_proof or fallback_sync_retry
        owned_native_fallback = (same_mount_fallback and not (same_mount_limit or fallback_to_copy or fallback_submount
                                                              or fallback_intent_stop or case.endswith("-temp")))
        fallback_temp = same_mount_fallback and case.endswith("-temp")
        stage_digest_probe = case.startswith("held-native-payload-copy-stage-digest-")
        stage_digest_changed_before = stage_digest_probe and case.endswith("-changed-before")
        stage_digest_changed_after = stage_digest_probe and case.endswith("-changed-after")
        stage_digest_busy = stage_digest_probe and case.endswith("-busy")
        stage_digest_refresh = stage_digest_probe and case.endswith("-refresh")
        stage_digest_mount = stage_digest_probe and case.endswith("-mount-during-proof")
        stage_digest_parent = stage_digest_probe and case.endswith("-parent-during-proof")
        hold_stage_digest = stage_digest_probe and not (stage_digest_changed_before or stage_digest_changed_after or stage_digest_busy)
        copy_mount_guard = stage_digest_probe or case.startswith("held-native-payload-copy-mount-guard-")
        held_copy_retirement = case.startswith("held-native-payload-retirement-")
        retirement_granted = held_copy_retirement and "-admitted-" in case
        retirement_claim_sync = retirement_granted and case.endswith("-claim-sync")
        retirement_stop = held_copy_retirement and case.endswith(("-stop-before", "-stop-after"))
        retirement_refresh = held_copy_retirement and case.endswith("-refresh-before")
        late_copy_mount = copy_mount_guard and case.endswith(("-late-mount", "-late-root-mount"))
        stop_at_copy_mount_guard = copy_mount_guard and case.endswith("-stop")
        cross_peer = (same_mount or copy_mount_guard or held_copy_retirement) and case.endswith("-cross-pair")
        progress_pair = "pair-b" if cross_peer else pair
        held_artifact = case == "held-native-payload-artifact-proof" or same_mount or copy_mount_guard or held_copy_retirement
        held_final_sync = case.startswith("held-native-payload-final-sync")
        held_final_tree = case.startswith("held-native-payload-final-tree")
        check_stage_witnesses = case == "held-native-payload-final-tree-stage-witnesses"
        no_legacy_claims = case == "held-native-payload-final-tree-no-legacy-claims"
        final_published = held_final_sync or held_final_tree or held_copy_retirement
        held_manifest = case.startswith("held-native-payload-manifest")
        check_stage_retry = case == "held-native-payload-manifest-stage-retry"
        force_fallback = case.startswith("held-native-payload-manifest-fallback")
        mismatch_receipt = case in ("held-native-payload-manifest-fallback-mismatched-receipt",
                                    "held-native-payload-manifest-atomic-mismatched-receipt")
        aliased_payload = case == "held-native-payload-path-alias"
        long_payload = case == "held-native-payload-admitted-long"
        renewing_remote = long_payload or case == "held-native-payload-remote-changed"
        peer_progress = held_artifact or check_stage_retry or check_stage_witnesses or no_legacy_claims or case in ("held-native-proof", "held-native-payload", "held-native-payload-manifest",
                                 "held-native-payload-final-sync", "held-native-payload-final-tree")
        held_operation = (held_payload and not aliased_payload) or case == "held-native-proof"
        if same_mount:
            final_root.mkdir()
        elif held_payload:
            mounts = (Path("/test-stage"), Path("/test-final"))
            if not all(path.is_mount() or path.is_dir() for path in mounts):
                pytest.skip("requires the native fixture's two same-device volume subpath mounts")
            stage_temp, final_temp = (TemporaryDirectory(dir=path) for path in mounts)
            fixture.addCleanup(stage_temp.cleanup)
            fixture.addCleanup(final_temp.cleanup)
            stage_root, final_root = Path(stage_temp.name), Path(final_temp.name)
            if aliased_payload:
                alias = Path(fixture.temp_dir) / "stage-mount-alias"
                alias.symlink_to(mounts[0], target_is_directory=True)
                stage_root = alias / stage_root.name
            # Linux refuses rename across these mount IDs despite their same
            # ext4 backing device and disjoint filesystem coordinates.
            stage_probe = stage_root / "rename-probe"
            stage_probe.mkdir()
            with pytest.raises(OSError) as move_error:
                stage_probe.rename(final_root / stage_probe.name)
            assert move_error.value.errno == errno.EXDEV and stage_root.stat().st_dev == final_root.stat().st_dev
            stage_probe.rmdir()
        controller._Controller__path_pairs_by_id[pair] = PathPair(str(remote_root), str(final_root), name=pair, id=pair)
        controller._Controller__path_pair_staging_paths[pair] = str(stage_root)
        final, remote, stage = (root / name for root in (final_root, remote_root, stage_root))
        for root in (stage if held_payload else final, remote):
            (root / "volume").mkdir(parents=True)
            (root.parent / "Held sibling").mkdir()
            (root.parent / "Held sibling" / "keep.bin").write_bytes(b"held sibling content")
            for leaf in ("one.bin", "two.bin"):
                path = root / "volume" / leaf
                path.write_bytes(leaf.encode())
                os.utime(path, ns=(1_700_000_000_000_000_000, 1_700_000_000_000_000_000))
            if case == "held-native-payload-manifest-fallback":
                # Fallback moves more than one child out of its owned root.
                top_level = root / "top-level.bin"
                top_level.write_bytes(b"another root entry")
                os.utime(top_level, ns=(1_700_000_000_000_000_000,) * 2)
            if held_artifact:
                # This is an exact Remote payload, despite its filename.
                named_payload = root / "volume/one.bin.lftp"
                named_payload.write_bytes(b"ordinary .lftp payload")
                os.utime(named_payload, ns=(1_700_000_000_000_000_000,) * 2)
            if same_mount_limit:
                for index in range(129):
                    extra = root / "volume" / f"part-{index:03d}.bin"
                    extra.write_bytes(b"fixture")
                    os.utime(extra, ns=(1_700_000_000_000_000_000,) * 2)
        local_extra = final / "historical"
        if not held_payload:
            local_extra.mkdir()
            (local_extra / "keep.bin").write_bytes(b"historic local-only content")
        if case == "absent-scaffold":
            stage_root.mkdir()
        else:
            (stage / "volume").mkdir(parents=True, exist_ok=held_payload)
        if case in ("verified-staged", "mismatched-staged"):
            (final / "volume/one.bin").rename(stage / "volume/one.bin")
        progress_remote = Path(fixture.temp_dir) / "peer-remote" if cross_peer else remote_root
        peer_stage, peer_final = (Path(fixture.temp_dir) / role for role in ("peer-stage", "peer-final"))
        if (copy_mount_guard or held_copy_retirement) and cross_peer:
            peer_stage_temp, peer_final_temp = (TemporaryDirectory(dir=root.parent) for root in (stage_root, final_root))
            fixture.addCleanup(peer_stage_temp.cleanup)
            fixture.addCleanup(peer_final_temp.cleanup)
            peer_stage, peer_final = Path(peer_stage_temp.name), Path(peer_final_temp.name)
        progress_stage = peer_stage if cross_peer else stage_root
        if peer_progress:
            peer = progress_remote / "Peer transfer"
            peer.mkdir(parents=True)
            (peer / "transfer.bin").write_bytes(b"x" * 100)
        peer_alias = case.startswith("peer-")
        if peer_alias or case == "held-native-proof" or cross_peer:
            for role, location in (("stage", peer_stage), ("final", peer_final)):
                if peer_alias and case.startswith(f"peer-{role}-alias"):
                    selected = stage if case.endswith("-stage") else final
                    location.symlink_to(selected / "volume", target_is_directory=True)
                else:
                    location.mkdir(exist_ok=(copy_mount_guard or held_copy_retirement) and cross_peer)
            peer_pair = "pair-b"
            controller._Controller__path_pairs_by_id[peer_pair] = PathPair(
                str(progress_remote if cross_peer else remote_root / "another-pair"),
                str(peer_final), name=peer_pair, id=peer_pair,
            )
            controller._Controller__path_pair_staging_paths[peer_pair] = str(peer_stage)

        def scanner(root, **kwargs):
            scanners = [LocalScanner(str(root), use_temp_file=False, path_pair_id=pair, **kwargs)]
            if cross_peer:
                options = {"staging_path": str(peer_stage)} if root == final_root else {}
                cross_root = peer_final if root == final_root else progress_remote
                scanners.append(LocalScanner(str(cross_root), use_temp_file=False, path_pair_id=peer_pair, **options))
            process = ScannerProcess(MultiPathLocalScanner(scanners), interval_in_ms=0, verbose=False)
            fixture.addCleanup(process.close_queues)
            return process

        local = scanner(final_root, staging_path=str(stage_root))
        source = scanner(remote_root)
        controller._Controller__local_scan_process = local
        controller._Controller__remote_scan_process = source
        if resume_active_scan:
            active_paths = {pair: str(stage_root)}
            if cross_peer:
                active_paths[peer_pair] = str(peer_stage)
            active_tree = MultiPathActiveScanner(active_paths, use_temp_file=False)
            active = ScannerProcess(active_tree, interval_in_ms=0, verbose=False)
            active.run_init()
            controller._Controller__active_scan_process = active
            controller._Controller__active_scanner = active_tree
            fixture.addCleanup(active.close_queues)
        if held_payload:
            config = Path(fixture.temp_dir) / "config"
            config.mkdir()
            controller._Controller__context.config.file_path = str(config / "settings.cfg")
            controller._Controller__sync_private_move_copies()
            fixture.addCleanup(controller._Controller__copy_ownership.close)
        fixture.addCleanup(controller._Controller__shutdown_collision_compare_worker)
        persist = controller._Controller__persist
        count = Controller._Controller__MAX_MOVE_FAILURES
        persist.stopped_file_names.update({file_id, sibling_id})
        persist.downloaded_file_names.add(file_id)
        persist.downloaded_timestamps[file_id] = 1_767_225_600.0
        persist.move_failure_counts.update({file_id: count, sibling_id: count})
        builder.set_stopped_files(persist.stopped_file_names)
        builder.set_downloaded_files(persist.downloaded_file_names)
        builder.set_downloaded_timestamps(persist.downloaded_timestamps)
        builder.set_move_failed_files({file_id, sibling_id})
        if crash_persist_path is not None:
            persist.to_file(str(crash_persist_path))

        backend = Lftp.__new__(Lftp)
        backend._Lftp__last_status_poll_healthy = True
        backend._Lftp__net_socket_buffer = ""
        backend._status_with_private_census = Mock(return_value=([], True, True))
        backend.queue = Mock(return_value=True)
        backend.kill = Mock(return_value=True)
        backend.raise_pending_error = Mock()
        controller._Controller__lftp = backend
        controller._Controller__next_lftp_status_poll_at = datetime.now()
        source.run_loop()
        local.run_loop()
        updater.update()
        controller._Controller__lftp_owner.status_future.result(timeout=3)
        for _ in range(5):
            updater.update()
        assert controller._has_current_complete_lftp_membership(controller._Controller__last_lftp_statuses)
        assert controller._Controller__lftp_idle_status_authoritative
        selected = controller._Controller__model.get_file(file_id)
        assert selected.state is ModelFile.State.MOVE_FAILED and selected.explicitly_stopped
        assert selected.complete_local_coverage and not builder.has_unresolved_staging_collision(file_id)
        if resume_retirement:
            persist_path = str(crash_persist_path or (config / "controller-state.json"))
            identity = controller._Controller__folder_resume_identity(selected)
            assert identity is not None
            persist.folder_resume_intents[file_id] = identity
            controller._Controller__persist_controller_path = persist_path
            controller._Controller__persist_controller_state = partial(persist.to_file, persist_path)
            persist.to_file(persist_path)
            assert ControllerPersist.from_file(persist_path).folder_resume_intents[file_id] == identity
        expected_children = {"volume", "top-level.bin"} if case == "held-native-payload-manifest-fallback" else {"volume"}
        assert {child.name for child in builder.get_remote_source_root(file_id).iter_children()} == expected_children
        # A separate unreadable directory can leave pair-wide local authority
        # unavailable. The exact native final proof still has a complete roster.
        controller._Controller__reconciled_local_path_pair_ids.discard(pair)

        if case in ("expired-idle", "expired-unknown", "lost-census"):
            controller._Controller__lftp_status_cache_expires_at = datetime.now() - timedelta(seconds=1)
        if case == "expired-unknown":
            controller._Controller__lftp_idle_status_authoritative = False
        elif case == "lost-census":
            controller._Controller__private_status_census_snapshot = None
        elif case in ("pending-child", "unrelated-owner"):
            work = child_id if case == "pending-child" else ModelFile.build_file_id("Another root", pair)
            controller._Controller__pending_validation_file_ids.add(work)
        elif case == "staged-payload":
            (stage / "volume" / "new.bin").write_bytes(b"preserve staging")
        elif case == "mismatched-staged":
            os.utime(stage / "volume/one.bin", ns=(1_700_000_010_000_000_000,) * 2)
        elif case == "staged-link":
            (stage / "volume" / "link").symlink_to(final / "volume")
        elif case == "unknown-dir":
            (stage / "unknown").mkdir()
        elif case == "sidecar":
            (stage_root / (name + ".lftp-pget-status")).write_bytes(b"held sidecar")
        elif case == "missing-final":
            (final / "volume" / "one.bin").unlink()
        elif case == "stale-final":
            os.utime(final / "volume" / "one.bin", ns=(1_700_000_010_000_000_000,) * 2)
        elif case == "unreconciled-source":
            controller._Controller__reconciled_remote_path_pair_ids.discard(pair)
        elif case == "inspection-bound":
            controller._FINALIZED_RETRY_MAX_ENTRIES = 1

        def topology(root):
            rows = {}
            for path in (root, *sorted(root.rglob("*"))) if root.exists() else ():
                info = path.lstat()
                rows[str(path)] = (info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
            return rows

        observed_roots = (stage, final) if held_operation else (stage_root, final_root)
        before = tuple(map(topology, observed_roots))
        existing_time = persist.downloaded_timestamps[file_id]
        enqueue = controller.queue_command
        dequeued = Event()
        payload_commands, payload_outcomes = [], []

        def drain(command):
            if command.action is Controller.Command.Action.RETRY_MOVE:
                if case == "expired-command":
                    command.retry_move_census_deadline = time.monotonic() - 0.1
                elif case == "deadline-while-held":
                    command.retry_move_census_deadline = time.monotonic() + 0.25
                if (renewing_remote or reject_effects or retry_handoff_sync or held_fallback_sync
                        or fallback_final_proof or fallback_owned_error or fallback_status_pending):
                    payload_commands.append(command)
                    command.add_callback(SimpleNamespace(
                        on_success=lambda: payload_outcomes.append(200),
                        on_failure=lambda _, code: payload_outcomes.append(code),
                    ))
            enqueue(command)
            dequeued.set()

        controller.queue_command = drain
        inspect_hook = nullcontext()
        stage_digest_update = Event()
        stage_digest_attempts = []
        stage_digest_busy_observed = Event()
        digest_hook = nullcontext()
        digest_commit_hook = nullcontext()

        def rewrite_staged_leaf():
            nonlocal before
            target = stage / "volume/one.bin"
            root_before = topology(stage)[str(stage)]
            directory_before = topology(stage)[str(target.parent)]
            leaf_before = target.stat()
            target.write_bytes(b"new.bin")
            os.utime(target, ns=(leaf_before.st_atime_ns, leaf_before.st_mtime_ns))
            leaf_after = target.stat()
            assert topology(stage)[str(stage)] == root_before
            assert topology(stage)[str(target.parent)] == directory_before
            assert os.path.samestat(leaf_before, leaf_after) and leaf_before.st_size == leaf_after.st_size
            assert leaf_before.st_mtime_ns == leaf_after.st_mtime_ns and leaf_before.st_ctime_ns != leaf_after.st_ctime_ns
            before = tuple(map(topology, observed_roots))
            stage_digest_update.set()

        if stage_digest_changed_before:
            prepare_copy_for_digest = MoveCopyAttempt.prepare

            def change_after_copy(*args, **kwargs):
                result = prepare_copy_for_digest(*args, **kwargs)
                if result is not None and not stage_digest_update.is_set():
                    rewrite_staged_leaf()
                return result

            inspect_hook = patch.object(MoveCopyAttempt, "prepare", change_after_copy)
        elif stage_digest_changed_after or stage_digest_busy:
            native_stage_digest = retirement_journal.source_tree_snapshot

            def hold_after_stage_digest(path, *args, **kwargs):
                snapshot = native_stage_digest(path, *args, **kwargs)
                caller = sys._getframe(1)
                if (Path(path) == stage and caller.f_code.co_name == "stage_is_current"
                        and caller.f_back.f_code.co_name in ("prepared_source_current", "publish_and_verify")):
                    stage_digest_attempts.append(snapshot)
                    if not entered.is_set():
                        locks = (controller._Controller__work_state_lock, controller._Controller__command_flow_lock,
                                 persist._ControllerPersist__lock)
                        copy_mount_locks.append(tuple(hold is not None and hold.thread_id == get_ident()
                                                      for hold in (lock._hold for lock in locks)))
                        entered.set()
                        assert release.wait(5), "native prepublish digest barrier expired"
                return snapshot

            digest_hook = patch.object(retirement_journal, "source_tree_snapshot", hold_after_stage_digest)
        if stage_digest_busy or stage_digest_changed_after:
            try_copy_commit = controller._Controller__try_prepared_copy_publication

            def observe_busy_commit(attempt, remote, token, receipt, retiring, operation):
                def after_grant():
                    if stage_digest_changed_after and not retiring and not stage_digest_update.is_set():
                        # The first real permit was busy. Change Stage after
                        # the replacement proof, inside the granted rename.
                        assert stage_digest_busy_observed.is_set() and len(stage_digest_attempts) >= 2
                        assert not final.exists()
                        rewrite_staged_leaf()
                    operation()

                result = try_copy_commit(attempt, remote, token, receipt, retiring, after_grant)
                if not result and not retiring:
                    stage_digest_busy_observed.set()
                return result

            digest_commit_hook = patch.object(controller, "_Controller__try_prepared_copy_publication", observe_busy_commit)

        copy_namespace_hook = nullcontext()
        digest_namespace_changed = Event()
        if stage_digest_mount:
            native_mountpoints = placement_publication.linux_mountinfo_mountpoints

            def mount_during_digest():
                return native_mountpoints() + ([str(stage / "volume")] if digest_namespace_changed.is_set() else [])

            copy_namespace_hook = patch.object(placement_publication, "linux_mountinfo_mountpoints", mount_during_digest)
        elif stage_digest_parent:
            root_proof = retirement_journal.roots_proof

            def changed_parent_during_digest(source, destination, roots):
                proof = root_proof(source, destination, roots)
                if Path(source) == stage and digest_namespace_changed.is_set():
                    parents = proof["staging"]["parents"]
                    path, (device, inode, mode) = next(iter(parents.items()))
                    parents[path] = [device, inode + 1, mode]
                return proof

            copy_namespace_hook = patch.object(retirement_journal, "roots_proof", changed_parent_during_digest)
        elif late_copy_mount:
            copy_ready = Event()
            prepare_copy = MoveCopyAttempt.prepare
            native_mountpoints = placement_publication.linux_mountinfo_mountpoints

            def report_late_mount(*args, **kwargs):
                result = prepare_copy(*args, **kwargs)
                if result is not None:
                    assert final.exists() is False and stage.is_dir()
                    copy_ready.set()
                return result

            def mountpoints_after_copy():
                mountpoint = stage if case.endswith("-late-root-mount") else stage / "volume"
                return native_mountpoints() + ([str(mountpoint)] if copy_ready.is_set() else [])

            inspect_hook = patch.object(MoveCopyAttempt, "prepare", report_late_mount)
            copy_namespace_hook = patch.object(placement_publication, "linux_mountinfo_mountpoints", mountpoints_after_copy)
        fallback_observations = []
        if peer_alias:
            verify = controller_module.inspect_completed_root

            def observed_fallback(*args, **kwargs):
                hold = controller._Controller__work_state_lock._hold
                fallback_observations.append(hold is not None and hold.thread_id == get_ident())
                return verify(*args, **kwargs)

            inspect_hook = patch.object(controller_module, "inspect_completed_root", observed_fallback)
        if case == "owner-during-inspection":
            verify = controller_module.inspect_completed_root

            def inspect_and_add_owner(*args, **kwargs):
                proved = verify(*args, **kwargs)
                assert proved
                controller._Controller__pending_validation_file_ids.add(child_id)
                return proved

            inspect_hook = patch.object(controller_module, "inspect_completed_root", inspect_and_add_owner)
        altered_after_proof = case in ("stop-after-proof", "refresh-after-proof", "stage-replaced-after-proof",
                                       "deadline-while-held", "shutdown-while-held")
        if altered_after_proof:
            verified, release = Event(), Event()
            verify = controller_module.inspect_completed_root

            def held_receipt(*args, **kwargs):
                proved = verify(*args, **kwargs)
                assert proved
                verified.set()
                assert release.wait(5)
                return proved

            inspect_hook = patch.object(controller_module, "inspect_completed_root", held_receipt)
        if case == "held-native-payload-manifest-replaced-scratch":
            prepare = MoveCopyAttempt.prepare
            replaced_scratch = Event()
            displaced = final_root / "outside-private-scratch"

            def replace_ready_payload(*args, **kwargs):
                prepared = prepare(*args, **kwargs)
                if prepared is not None and not replaced_scratch.is_set():
                    payload_path = Path(prepared.path if hasattr(prepared, "path") else prepared)
                    original = payload_path.stat()
                    payload_path.rename(displaced)
                    payload_path.mkdir()
                    (payload_path / "foreign").write_bytes(b"replacement scratch data")
                    assert not os.path.samestat(original, payload_path.stat())
                    replaced_scratch.set()
                return prepared

            inspect_hook = patch.object(MoveCopyAttempt, "prepare", replace_ready_payload)
        if mismatch_receipt:
            prepare = MoveCopyAttempt.prepare
            mismatched_receipt = Event()

            def return_incomplete_receipt(*args, **kwargs):
                prepared = prepare(*args, **kwargs)
                if prepared is not None and not mismatched_receipt.is_set():
                    nested_entry = Path("volume/one.bin")
                    manifest = tuple(entry for entry in prepared.manifest if Path(entry[0]) != nested_entry)
                    assert len(manifest) == len(prepared.manifest) - 1
                    assert prepared.is_current()
                    mismatched_receipt.set()
                    return replace(prepared, manifest=manifest)
                return prepared

            inspect_hook = patch.object(MoveCopyAttempt, "prepare", return_incomplete_receipt)

        rename_hook = nullcontext()
        clear_native_hook = nullcontext()
        owned_fallback_hook = nullcontext()
        owned_rejections = []
        if force_fallback:
            rename = placement_publication.rename_no_replace
            fallback_attempts = []

            def disable_temporary_root_rename(src, dst):
                nonlocal before
                if Path(src).name == "payload" and Path(os.path.realpath(dst)) == final:
                    fallback_attempts.append(str(final))
                    if case == "held-native-payload-manifest-fallback-foreign-final":
                        final.mkdir()
                        (final / "foreign").write_bytes(b"untouched external destination")
                        before = tuple(map(topology, observed_roots))
                    raise OSError(errno.ENOSYS, "native no-replace root rename unavailable in fixture", dst)
                return rename(src, dst)

            rename_hook = patch.object(placement_publication, "rename_no_replace",
                                       side_effect=disable_temporary_root_rename)
        if same_mount_fallback:
            rename = placement_publication.rename_no_replace
            fallback_attempts = []

            def disable_native_stage_rename(src, dst):
                if Path(os.path.realpath(src)) == stage and Path(os.path.realpath(dst)) == final:
                    fallback_attempts.append(str(final))
                    raise OSError(errno.ENOSYS, "native no-replace Stage rename unavailable in fixture", dst)
                return rename(src, dst)

            rename_hook = patch.object(placement_publication, "rename_no_replace", disable_native_stage_rename)
            if unresolved_fallback:
                clear_native_hook = patch.object(retirement_journal.NativeRenameBinding, "clear_rejected",
                                                 return_value=False)
            if fallback_to_copy or fallback_owned_error:
                owned_rename = os.rename

                def disable_owned_stage_rename(src, dst, *, src_dir_fd=None, dst_dir_fd=None):
                    if (src_dir_fd is not None and dst_dir_fd is not None and src == stage.name and dst == final.name
                            and Path(os.path.realpath(f"/proc/self/fd/{src_dir_fd}")) == stage_root
                            and Path(os.path.realpath(f"/proc/self/fd/{dst_dir_fd}")) == final_root):
                        assert final.is_dir() and not list(final.iterdir())
                        if fallback_owned_error:
                            owned_rename(src, dst, src_dir_fd=src_dir_fd, dst_dir_fd=dst_dir_fd)
                            raise OSError(errno.EIO, "fixture lost confirmation after the owned rename", str(final))
                        owned_rejections.append(str(final))
                        raise OSError(errno.ENOSYS, "owned Stage rename unavailable in fixture", str(final))
                    return owned_rename(src, dst, src_dir_fd=src_dir_fd, dst_dir_fd=dst_dir_fd)

                owned_fallback_hook = patch.object(os, "rename", disable_owned_stage_rename)
            if fallback_submount:
                ismount = os.path.ismount

                def nested_stage_mount(path):
                    return (bool(fallback_attempts) and Path(path) == stage / "volume") or ismount(path)

                owned_fallback_hook = patch.object(os.path, "ismount", nested_stage_mount)

        fallback_entered, fallback_release = Event(), Event()
        fallback_locks = []
        if fallback_sync_retry or held_fallback_sync:
            rejected_fallback_sync = Event()
            native_config_sync = retirement_journal.sync_directory

            def reject_one_fallback_sync(path, **kwargs):
                if (path == str(config) and fallback_attempts and not rejected_fallback_sync.is_set()
                        and retirement_journal.native_pending_names(str(config / "settings.cfg")) == {}):
                    assert stage.is_dir() and not final.exists()
                    rejected_fallback_sync.set()
                    if fallback_sync_retry:
                        raise OSError(errno.EIO, "native fallback cleanup sync failure")
                    locks = (controller._Controller__work_state_lock, controller._Controller__command_flow_lock,
                             persist._ControllerPersist__lock)
                    held = tuple(hold is not None and hold.thread_id == get_ident()
                                 for hold in (lock._hold for lock in locks))
                    fallback_locks.append(held)
                    print(f"{case}: rejected_intent_work_flow_persist={held}", flush=True)
                    fallback_entered.set()
                    assert fallback_release.wait(5), "native rejected-intent config sync barrier expired"
                return native_config_sync(path, **kwargs)

            clear_native_hook = patch.object(retirement_journal, "sync_directory", reject_one_fallback_sync)

        stage_manifest_hook = nullcontext()
        native_admission_hook = nullcontext()
        directory_handoff_hook = nullcontext()
        check_directory_handoff = (
            (directory_final_proof and not resume_unconfirmed)
            or (directory_intent_sync and not (intent_stop or intent_refresh))
            or case in (
                "held-native-payload-same-mount-same-pair", "held-native-payload-same-mount-cross-pair",
            )
            or owned_native_fallback
        )
        if check_stage_retry:
            stage_manifest = placement_publication.publication_tree_manifest
            scans = []

            def observed_stage_manifest(path):
                if Path(os.path.realpath(path)) == stage:
                    scans.append(time.monotonic())
                return stage_manifest(path)

            stage_manifest_hook = patch.object(placement_publication, "publication_tree_manifest", observed_stage_manifest)
        if same_mount:
            stage_manifest = placement_publication.publication_tree_manifest
            late_arrived = Event()
            native_reads = []
            original_inode = stage.stat().st_ino
            if fallback_final_proof:
                original_hash = hashlib.sha256((stage / "volume/one.bin").read_bytes()).hexdigest()

            def observe_native_manifest(path):
                result = stage_manifest(path)
                if Path(path) == stage:
                    locks = (controller._Controller__work_state_lock, persist._ControllerPersist__lock)
                    native_reads.append(tuple(
                        hold is not None and hold.thread_id == get_ident()
                        for hold in (lock._hold for lock in locks)
                    ))
                return result

            native_publish = placement_publication.rename_staging_no_replace

            def observe_native_admission(src, dst, *args, **kwargs):
                nonlocal before
                if Path(src) == stage and not late_arrived.is_set():
                    if same_mount_status:
                        (stage / "volume/one.bin.lftp-pget-status").write_bytes(b"ordinary LFTP status fixture")
                        late_arrived.set()
                    elif same_mount_late_leaf:
                        leaf = stage / "volume/two.bin"
                        folder_before = leaf.parent.stat()
                        leaf_before = leaf.stat()
                        leaf.write_bytes(b"bad.bin")
                        os.utime(leaf, ns=(leaf_before.st_atime_ns, leaf_before.st_mtime_ns))
                        assert os.path.samestat(leaf_before, leaf.stat()) and leaf.stat().st_ctime_ns != leaf_before.st_ctime_ns
                        assert leaf.parent.stat() == folder_before
                        late_arrived.set()
                    if case.endswith("-late-artifact") and not late_arrived.is_set():
                        ctime = stage.stat().st_ctime_ns
                        (stage / "volume/two.bin.lftp").write_bytes(b"late temporary payload")
                        assert stage.stat().st_ctime_ns == ctime
                        late_arrived.set()
                    elif case.endswith("-late-final") and not late_arrived.is_set():
                        final.mkdir()
                        (final / "foreign").write_bytes(b"untouched external destination")
                        late_arrived.set()
                    if late_arrived.is_set():
                        before = tuple(map(topology, observed_roots))
                return native_publish(src, dst, *args, **kwargs)

            stage_manifest_hook = patch.object(placement_publication, "publication_tree_manifest", observe_native_manifest)
            native_admission_hook = patch.object(placement_publication, "rename_staging_no_replace", observe_native_admission)

        if check_directory_handoff:
            handoff = retirement_journal.NativeRenameBinding.handoff
            directory_cleanup = Event()
            handoff_entered, handoff_release = Event(), Event()

            def observe_directory_handoff(binding, *args, **kwargs):
                if binding.directory and binding.source == str(stage):
                    assert file_id in persist.final_move_succeeded_file_names
                    assert retirement_journal.read(binding.path)["phase"] == "settled"
                    if hold_before_handoff:
                        handoff_entered.set()
                        assert handoff_release.wait(5), "journal handoff barrier expired"
                    handoff(binding, *args, **kwargs)
                    directory_cleanup.set()
                else:
                    handoff(binding, *args, **kwargs)

            directory_handoff_hook = patch.object(retirement_journal.NativeRenameBinding, "handoff", observe_directory_handoff)

        with inspect_hook, rename_hook, stage_manifest_hook, native_admission_hook, directory_handoff_hook, clear_native_hook, \
                owned_fallback_hook, copy_namespace_hook, digest_hook, digest_commit_hook, \
                patch.object(ControllerHandler, "_ACTION_TIMEOUT", 1.5 if long_payload or fallback_proof_timeout else 5), \
                patch.object(controller, "_Controller__move_from_staging",
                                       wraps=controller._Controller__move_from_staging) as move, \
                ThreadPoolExecutor(max_workers=3 if stop_at_copy_mount_guard or held_copy_retirement else 2) as requests:
            url = "/server/command/retry_move/Already%20finalized?" + urlencode({"file_id": file_id})
            if held_operation:
                controller._FINALIZED_RETRY_INSPECTION_SECONDS = 5.0
                controller._Controller__started = True
                controller._Controller__mp_logger = Mock()
                entered, release = ((handoff_entered, handoff_release) if hold_before_handoff else (Event(), Event()))
                if held_fallback_sync or fallback_stage_proof or fallback_worker_proof:
                    entered, release = fallback_entered, fallback_release
                fallback_tree_reads = []
                fallback_final_locks = []
                copy_mount_locks = []
                cleanup_entered = Event()
                nested_stage = (stage / "volume").stat()
                scandir = os.scandir
                copyfile = shutil.copyfile
                fsync = os.fsync
                lstat = os.lstat
                payload = (stage / "volume/one.bin").stat() if held_payload else None
                witness_reads = []
                witness_code = (retirement_journal.source_tree_witness.__code__,
                                retirement_journal.source_tree_snapshot.__code__)
                publication_code = placement_publication.publish_staging_no_replace.__code__

                def admission_witness_walk():
                    # Direct reads by the publisher establish the copy admission witness.
                    frame = sys._getframe(1)
                    while frame is not None:
                        if frame.f_code in witness_code:
                            caller = frame.f_back
                            return caller is not None and caller.f_code is publication_code
                        frame = frame.f_back
                    return False

                def held_final_parent_sync(descriptor):
                    parent = Path(os.path.realpath(f"/proc/self/fd/{descriptor}"))
                    if fallback_final_sync and parent == final_root and final.is_dir() and not stage.exists() and not entered.is_set():
                        hold_fallback_final("parent_fsync")
                    if parent == final_root and final.is_dir() and stage.is_dir() and not entered.is_set():
                        entered.set()
                        assert release.wait(5), "native Final parent fsync barrier expired"
                        if case == "held-native-payload-final-sync-error":
                            raise OSError(errno.EIO, "synthetic Final directory sync failure")
                    return fsync(descriptor)

                def held_directory_intent_sync(descriptor):
                    frame = sys._getframe(1)
                    while frame is not None and frame.f_code is not retirement_journal.write.__code__:
                        frame = frame.f_back
                    if not entered.is_set() and frame is not None:
                        record = frame.f_locals["record"]
                        if record["version"] == 5 and record["phase"] == "intent" and record["source"] == str(stage):
                            entered.set()
                            assert release.wait(5), "native directory intent write barrier expired"
                    return fsync(descriptor)

                def held_recovery_binding(path, *args, **kwargs):
                    if path == str(final) and not entered.is_set() and not stage.exists():
                        frame = sys._getframe(1)
                        if (frame.f_code.co_name == "safe_local_candidate" and
                                frame.f_globals.get("__name__") == "controller.storage_geometry"):
                            entered.set()
                            assert release.wait(5), "native directory binding barrier expired"
                    return lstat(path, *args, **kwargs)

                prepare_state = persist._prepare_file
                scan_mutex_held = False
                scan_request_finished = Event()
                late_local_scan_requested = Event()
                busy_commit = Event()
                native_commit_observed = []

                def hold_prepublication_final_stat(path, *args, **kwargs):
                    if (os.path.normpath(path) == str(final / "volume/one.bin") and not entered.is_set()
                            and (file_id in persist.folder_resume_intents) == native_commit_admission
                            and file_id not in persist.final_move_succeeded_file_names):
                        frame = sys._getframe(1)
                        while frame is not None:
                            if frame.f_code.co_name in ("receipt_is_current", "verify_and_commit", "__write_folder_record"):
                                entered.set()
                                assert release.wait(5), "prepublication Final stat barrier expired"
                                break
                            frame = frame.f_back
                    return lstat(path, *args, **kwargs)

                def observe_native_commit(attempt, expected):
                    outcome = try_native_commit(attempt, expected)
                    if attempt.scope.file_id == file_id:
                        native_commit_observed.append(outcome)
                        if outcome is NativeChildStep.WAITING:
                            busy_commit.set()
                    return outcome

                def held_terminal_scan(*args, **kwargs):
                    nonlocal scan_mutex_held
                    selected_request = (file_id in persist.final_move_succeeded_file_names and not entered.is_set()
                                        and (resume_active_scan
                                             or (resume_local_scan and kwargs.get("caller") == "manual_move_retry")
                                             or (final_local and args == (pair,) and directory_cleanup.is_set()
                                                 and kwargs.get("caller") == "final_move")))
                    if selected_request:
                        scan_mutex.acquire()
                        scan_mutex_held = True
                        entered.set()
                    result = force_terminal_scan(*args, **kwargs)
                    if selected_request:
                        scan_request_finished.set()
                        if active_scan_error or local_scan_retry:
                            raise OSError(errno.EIO, "scanner wake failed")
                    if ((resume_local_scan and args == (pair,) or local_scan_retry and not args)
                            and kwargs.get("caller") == "final_move"
                            and controller._Controller__native_children.find(file_id) is None):
                        late_local_scan_requested.set()
                    return result

                def hold_handoff_final_stat(path, *args, **kwargs):
                    if path == str(final) and not entered.is_set() and file_id in persist.final_move_succeeded_file_names:
                        frame = sys._getframe(1)
                        while frame is not None:
                            if frame.f_code is handoff.__code__:
                                entered.set()
                                assert release.wait(5), "handoff Final stat barrier expired"
                                break
                            frame = frame.f_back
                    return lstat(path, *args, **kwargs)

                def hold_post_handoff_stat(path, *args, **kwargs):
                    if path == str(final) and directory_cleanup.is_set() and not entered.is_set():
                        frame = sys._getframe(1)
                        while frame is not None:
                            if frame.f_code is retirement_journal.NativeRenameReceipt.final_is_current.__code__:
                                entered.set()
                                assert release.wait(5), "post-handoff Final stat barrier expired"
                                break
                            frame = frame.f_back
                    return lstat(path, *args, **kwargs)

                @contextmanager
                def held_resume_retirement(path, serialize):
                    with prepare_state(path, serialize) as prepared:
                        if (path == persist_path and not entered.is_set() and not stage.exists()
                                and file_id not in ControllerPersist.from_file(prepared).folder_resume_intents):
                            entered.set()
                            assert release.wait(5), "folder resume retirement write barrier expired"
                            if resume_error:
                                raise OSError(errno.EIO, "folder resume retirement write failed")
                        yield prepared

                def hold_fallback_final(phase):
                    locks = (controller._Controller__work_state_lock, controller._Controller__command_flow_lock,
                             persist._ControllerPersist__lock)
                    held = tuple(hold is not None and hold.thread_id == get_ident()
                                 for hold in (lock._hold for lock in locks))
                    fallback_final_locks.append(held)
                    print(f"{case}: fallback_final_{phase}_work_flow_persist={held}", flush=True)
                    entered.set()
                    assert release.wait(5), "native fallback Final proof barrier expired"

                retired_claim = None

                def hold_copy_retirement(phase):
                    locks = (controller._Controller__work_state_lock, controller._Controller__command_flow_lock,
                             persist._ControllerPersist__lock)
                    held = tuple(hold is not None and hold.thread_id == get_ident()
                                 for hold in (lock._hold for lock in locks))
                    print(f"{case}: {phase}_work_flow_persist={held}", flush=True)
                    entered.set()
                    assert release.wait(5), "native Stage retirement barrier expired"

                def held_scandir(path):
                    if held_fallback_sync or stage_digest_busy or stage_digest_changed_after:
                        return scandir(path)
                    if retirement_claim_sync:
                        return scandir(path)
                    if held_copy_retirement:
                        if not entered.is_set() and not isinstance(path, int) and Path(os.path.realpath(path)) == stage / "volume":
                            frame = sys._getframe(1)
                            held_phase = "plan_copy_claim" if retirement_granted else "settle_verified_copy"
                            while frame is not None and frame.f_code.co_name != held_phase:
                                frame = frame.f_back
                            if frame is not None:
                                assert stage.is_dir() and final.is_dir()
                                hold_copy_retirement(held_phase)
                    elif hold_stage_digest:
                        if not entered.is_set() and not isinstance(path, int) and Path(os.path.realpath(path)) == stage / "volume":
                            frame = sys._getframe(1)
                            while frame is not None and frame.f_code.co_name not in ("prepared_source_current", "publish_and_verify"):
                                frame = frame.f_back
                            if frame is not None:
                                assert stage.is_dir() and not final.exists()
                                locks = (controller._Controller__work_state_lock, controller._Controller__command_flow_lock,
                                         persist._ControllerPersist__lock)
                                held = tuple(hold is not None and hold.thread_id == get_ident()
                                             for hold in (lock._hold for lock in locks))
                                copy_mount_locks.append(held)
                                print(f"{case}: prepublish_stage_digest_work_flow_persist={held}", flush=True)
                                entered.set()
                                assert release.wait(5), "native Stage digest barrier expired"
                    elif copy_mount_guard and not stage_digest_busy:
                        frame = sys._getframe(1)
                        if (not isinstance(path, int) and Path(os.path.realpath(path)) == stage / "volume"
                                and frame.f_code.co_name == "visit" and frame.f_globals.get("__name__") == "controller.placement_publication"):
                            while frame is not None and frame.f_code.co_name != "reject_nested_mounts_or_reparse_points":
                                frame = frame.f_back
                            if frame is not None:
                                assert not final.exists() and stage.is_dir()
                                locks = (controller._Controller__work_state_lock, controller._Controller__command_flow_lock,
                                         persist._ControllerPersist__lock)
                                held = tuple(hold is not None and hold.thread_id == get_ident()
                                             for hold in (lock._hold for lock in locks))
                                copy_mount_locks.append(held)
                                if not entered.is_set():
                                    print(f"{case}: copy_mount_guard_work_flow_persist={held}", flush=True)
                                    entered.set()
                                    assert release.wait(5), "native copy mount guard barrier expired"
                    elif fallback_stage_proof or fallback_worker_proof:
                        resolved = Path(os.path.realpath(f"/proc/self/fd/{path}" if isinstance(path, int) else path))
                        caller = sys._getframe(1)
                        if resolved == stage / "volume" and fallback_attempts:
                            while caller is not None:
                                inline = caller.f_code is placement_publication.rename_owned_directory.__code__
                                worker = caller.f_code is retirement_journal._native_directory_matches.__code__
                                if inline:
                                    fallback_tree_reads.append("inline")
                                if not entered.is_set() and (inline and fallback_stage_proof or worker and fallback_worker_proof):
                                    locks = (controller._Controller__work_state_lock,
                                             controller._Controller__command_flow_lock, persist._ControllerPersist__lock)
                                    held = tuple(hold is not None and hold.thread_id == get_ident()
                                                 for hold in (lock._hold for lock in locks))
                                    print(f"{case}: fallback_stage_work_flow_persist={held}", flush=True)
                                    if fallback_worker_proof:
                                        assert held == (False, False, False)
                                    entered.set()
                                    assert release.wait(5), "owned fallback Stage proof barrier expired"
                                    break
                                caller = caller.f_back
                    elif directory_final_proof:
                        resolved = Path(os.path.realpath(f"/proc/self/fd/{path}" if isinstance(path, int) else path))
                        if fallback_final_proof and resolved == final / "volume" and not entered.is_set():
                            hold_fallback_final("tree")
                        elif (isinstance(path, int) and not entered.is_set() and
                                Path(os.path.realpath(f"/proc/self/fd/{path}")) == final / "volume"):
                            frame = sys._getframe(1)
                            assert frame.f_globals.get("__name__") == "controller.retirement_journal"
                            entered.set()
                            assert release.wait(5), "native directory Final proof barrier expired"
                    elif held_artifact and not stage_digest_busy and not entered.is_set():
                        frame = sys._getframe(1)
                        legacy = frame.f_code.co_name == "visit" and frame.f_back.f_code.co_name in (
                            "__source_has_lftp_temp_artifact", "visit",
                        )
                        if same_mount:
                            legacy = frame.f_globals.get("__name__") == "controller.placement_manifest"
                            captured = (frame.f_code.co_name == "inspect" and
                                        frame.f_locals.get("stage_directories") is not None and
                                        callable(frame.f_locals.get("record_stage_entry")))
                        else:
                            captured = frame.f_code.co_name == "inspect" and frame.f_locals.get("stage_witness") is not None
                        resolved = Path(os.path.realpath(f"/proc/self/fd/{path}" if isinstance(path, int) else path))
                        if resolved == stage / "volume" and (legacy or captured):
                            entered.set()
                            assert release.wait(5), "native Stage artifact proof barrier expired"
                    elif held_final_tree:
                        resolved = None if isinstance(path, int) else Path(os.path.realpath(path))
                        if no_legacy_claims and resolved == config and not entered.is_set():
                            frame = sys._getframe(1)
                            while frame is not None and frame.f_code.co_filename != controller_module.__file__:
                                frame = frame.f_back
                            if frame is not None and frame.f_code.co_name == "__cleanup_empty_retired_source_claims":
                                cleanup_entered.set()
                                entered.set()
                                assert release.wait(5), "native legacy cleanup config scandir barrier expired"
                        if check_stage_witnesses and resolved in (stage, stage / "volume") and admission_witness_walk():
                            lock = controller._Controller__work_state_lock._hold
                            witness_reads.append((resolved.relative_to(stage).as_posix(),
                                                  lock is not None and lock.thread_id == get_ident()))
                        if resolved == final / "volume" and stage.is_dir() and not entered.is_set():
                            entered.set()
                            assert release.wait(5), "native Final tree scandir barrier expired"
                            if case == "held-native-payload-final-tree-error":
                                raise OSError(errno.EIO, "synthetic Final directory verification failure")
                    elif held_manifest:
                        if isinstance(path, int):
                            return scandir(path)
                        resolved = Path(os.path.realpath(path))
                        if resolved.name == "payload" and resolved.parent.parent == final_root and \
                                resolved.parent.name.startswith(".seedsync-publish-"):
                            entered.set()
                            assert release.wait(5), "native scratch manifest barrier expired"
                    elif isinstance(path, int) and os.path.samestat(nested_stage, os.fstat(path)):
                        entered.set()
                        assert release.wait(5), "native descriptor barrier expired"
                    return scandir(path)

                def held_copyfile(src, dst, **kwargs):
                    if os.path.samestat(payload, os.stat(src)):
                        entered.set()
                        assert release.wait(5), "native copy barrier expired"
                        if case == "held-native-payload-copy-failure":
                            raise OSError(errno.EIO, "synthetic payload read error")
                    return copyfile(src, dst, **kwargs)

                check_stage_artifacts = controller._Controller__source_has_lftp_temp_artifact

                def check_artifacts_before_publish(staging, source, target):
                    if final_published and target == file_id:
                        assert not entered.is_set(), "Final settlement repeated the Stage artifact traversal"
                    return check_stage_artifacts(staging, source, target)

                plan = retirement_journal.plan_copy_claim

                def change_before_journal(src, dst, *args, **kwargs):
                    nonlocal before
                    assert kwargs.get("expected_final_snapshot") is not None
                    leaf = Path(dst) / "volume/one.bin"
                    original = leaf.stat()
                    leaf.write_bytes(b"bad.bin")
                    os.utime(leaf, ns=(original.st_atime_ns, original.st_mtime_ns))
                    before = tuple(map(topology, observed_roots))
                    return plan(src, dst, *args, **kwargs)

                journal_patch = patch.object(retirement_journal, "plan_copy_claim", change_before_journal) \
                    if case == "held-native-payload-final-tree-after-proof" else nullcontext()
                if fallback_temp:
                    require_exact_stage = placement_publication._require_retry_stage_rename

                    def arrive_before_owned_rename(path, dst, proof):
                        nonlocal before
                        if Path(path) == stage and sys._getframe(1).f_code is placement_publication.rename_owned_directory.__code__:
                            assert final.is_dir() and not list(final.iterdir())
                            (stage / "volume/two.bin.lftp").write_bytes(b"late temporary payload")
                            late_arrived.set()
                            before = (topology(stage), {})
                        return require_exact_stage(path, dst, proof)

                    journal_patch = patch.object(placement_publication, "_require_retry_stage_rename", arrive_before_owned_rename)
                effects_rejected = Event()
                native_start = Thread.start

                def reject_first_effects(thread):
                    if (thread.name == "SeedSyncNativeChild" and not effects_rejected.is_set()
                            and directory_cleanup.is_set()
                            and file_id in getattr(controller, "_Controller__current_process_final_publication_file_ids", set())):
                        effects_rejected.set()
                        raise RuntimeError("fixture placement thread capacity")
                    return native_start(thread)

                config_sync_rejected = Event()
                native_sync_directory = retirement_journal.sync_directory

                def held_claim_parent_sync(path, **kwargs):
                    nonlocal retired_claim
                    if path == str(stage.parent) and not stage.exists() and not entered.is_set():
                        claims = list(stage.parent.glob(".seedsync-retire-*"))
                        if claims and Path(claims[0] / "volume/one.bin").is_file():
                            retired_claim, = claims
                            assert os.path.samestat(payload, (retired_claim / "volume/one.bin").stat())
                            hold_copy_retirement("claim_parent_sync")
                    return native_sync_directory(path, **kwargs)

                def fail_one_config_sync(path, **kwargs):
                    if path == str(config) and not config_sync_rejected.is_set() and handoff_entered.is_set():
                        frame = sys._getframe(1)
                        while frame is not None:
                            if frame.f_code is handoff.__code__:
                                assert retirement_journal.native_pending_names(str(config / "settings.cfg")) == {}
                                assert not stage.exists() and final.stat().st_ino == original_inode
                                assert (final / "volume/one.bin").read_bytes() == b"one.bin"
                                config_sync_rejected.set()
                                raise OSError(errno.EIO, "one post-unlink directory sync failure")
                            frame = frame.f_back
                    return native_sync_directory(path, **kwargs)

                hold_handoff = nullcontext()
                commit_hook = nullcontext()
                if reject_effects:
                    commit_hook = patch.object(Thread, "start", reject_first_effects)
                elif retry_handoff_sync:
                    commit_hook = patch.object(retirement_journal, "sync_directory", fail_one_config_sync)
                if resume_native_commit:
                    hold_native = patch.object(os, "lstat", hold_prepublication_final_stat)
                    if native_commit_busy or native_commit_busy_stale or native_commit_stop:
                        try_native_commit = controller._Controller__try_native_publication_commit
                        commit_hook = patch.object(
                            controller, "_Controller__try_native_publication_commit", observe_native_commit,
                        )
                elif hold_before_handoff:
                    hold_native = nullcontext()
                elif post_handoff:
                    hold_native = patch.object(os, "lstat", hold_post_handoff_stat)
                elif terminal_scan:
                    scanner = active if resume_active_scan else local
                    force_terminal_scan = scanner.force_scan
                    scan_mutex = scanner._ScannerProcess__scan_target_queue.mutex
                    hold_native = patch.object(scanner, "force_scan", held_terminal_scan)
                    if resume_local_scan:
                        hold_handoff = patch.object(os, "lstat", hold_handoff_final_stat)
                elif resume_retirement:
                    hold_native = patch.object(persist, "_prepare_file", held_resume_retirement)
                elif directory_recovery_binding:
                    hold_native = patch.object(os, "lstat", held_recovery_binding)
                elif directory_intent_sync:
                    hold_native = patch.object(os, "fsync", held_directory_intent_sync)
                elif held_final_sync or fallback_final_sync:
                    hold_native = patch.object(os, "fsync", held_final_parent_sync)
                elif held_payload and not (held_artifact or held_manifest or held_final_tree):
                    hold_native = patch.object(shutil, "copyfile", held_copyfile)
                else:
                    hold_native = patch.object(os, "scandir", held_scandir)
                with ExitStack() as guards, ThreadPoolExecutor(max_workers=1) as processing:
                    for guard in (
                            hold_native, hold_handoff, journal_patch, commit_hook,
                            patch.object(ControllerHandler, "_queue_action_timeout", return_value=3),
                            patch.object(controller, "_Controller__source_has_lftp_temp_artifact",
                                         check_artifacts_before_publish),
                    ):
                        guards.enter_context(guard)
                    if retirement_granted and not retirement_stop:
                        runtime_refresh = guards.enter_context(patch.object(
                            controller, "_Controller__replace_path_pair_runtime", return_value=None,
                        ))
                        stage_hashes = tuple(hashlib.sha256((stage / "volume" / leaf).read_bytes()).digest()
                                             for leaf in ("one.bin", "two.bin"))
                    if retirement_claim_sync:
                        guards.enter_context(patch.object(retirement_journal, "sync_directory", held_claim_parent_sync))
                    retry = requests.submit(app.post, url, expect_errors=True)
                    try:
                        assert dequeued.wait(1), "Retry Move did not reach command admission"
                        admission_deadline = time.monotonic() + 2.0
                        while not entered.is_set() and not (fallback_stage_proof and retry.done()):
                            work = processing.submit(controller.process)
                            while not work.done() and not entered.wait(0.005):
                                assert time.monotonic() < admission_deadline, "Retry Move did not reach its native operation"
                            if work.done():
                                work.result()
                            assert time.monotonic() < admission_deadline, "Retry Move did not reach its native operation"
                        if fallback_stage_proof and not entered.is_set():
                            assert retry.result(timeout=1).status_code == 200 and not fallback_tree_reads
                        if retirement_granted and not retirement_stop:
                            generation = controller._Controller__path_pair_refresh_generation
                            controller.refresh_path_pairs()
                            assert not controller._Controller__path_pair_refresh_requested
                            assert controller._Controller__path_pair_refresh_generation == generation
                            assert controller._Controller__deferred_path_pair_refresh is not None
                        if (held_artifact or held_manifest or final_published) and peer_progress:
                            peer_url = "/server/command/queue/Peer%20transfer?" + urlencode({
                                "file_id": ModelFile.build_file_id(peer.name, progress_pair),
                            })
                            dequeued.clear()
                            started_at = time.monotonic()
                            queue = requests.submit(app.post, peer_url, expect_errors=True)
                            if not dequeued.wait(1):
                                if directory_intent_sync:
                                    assert not queue.done(), "peer Queue replied during the old intent write"
                                    for lock in (controller._Controller__work_state_lock, controller._Controller__command_flow_lock,
                                                 persist._ControllerPersist__lock):
                                        assert not lock.acquire(blocking=False), "legacy intent write released a shared lock"
                                    print(f"{case}: queue_pending_ms={(time.monotonic() - started_at) * 1000:.1f}")
                                if hold_stage_digest or held_copy_retirement:
                                    assert not queue.done()
                                    print(f"{case}: held_digest_peer_queue_pending_ms={(time.monotonic() - started_at) * 1000:.1f}", flush=True)
                                pytest.fail("peer Queue did not reach command admission during the held native operation")
                        if directory_intent_sync:
                            assert stage.stat().st_ino == original_inode and not final.exists()
                            assert file_id not in persist.final_move_succeeded_file_names
                        if cleanup_entered.is_set():
                            assert stage.is_dir() and not final.exists()
                            with pytest.raises(TimeoutError):
                                work.result(timeout=0.5)
                            assert not queue.done()
                            pytest.fail("ordinary placement held peer Queue during unnecessary legacy marker scandir")
                        if final_published:
                            assert final.is_dir() and ((retired_claim is not None and retired_claim.is_dir()
                                                       and not stage.exists()) if retirement_claim_sync else stage.is_dir())
                            assert file_id not in persist.final_move_succeeded_file_names
                            try:
                                work.result(timeout=0.5)
                            except TimeoutError:
                                if peer_progress:
                                    assert not queue.done(), "peer Queue settled during the old owner-thread fsync"
                                if held_copy_retirement:
                                    print(f"{case}: queue_pending_ms={(time.monotonic() - started_at) * 1000:.1f}", flush=True)
                                phase = ("Stage retirement witness" if held_copy_retirement else
                                         "tree verification" if held_final_tree else "parent fsync")
                                pytest.fail(f"held native Final {phase} still owns the controller turn with peer Queue pending")
                        elif held_artifact:
                            try:
                                work.result(timeout=0.5)
                            except TimeoutError:
                                assert not queue.done(), "peer Queue settled during the legacy artifact traversal"
                                for lock in (controller._Controller__work_state_lock, persist._ControllerPersist__lock):
                                    assert not lock.acquire(blocking=False), "legacy walk released a shared lock"
                                print(f"{case}: queue_pending_ms={(time.monotonic() - started_at) * 1000:.1f}")
                                phase = ("directory recovery binding" if directory_recovery_binding else
                                         "active scan request" if resume_active_scan else
                                         "early local scan request" if resume_local_scan else
                                         "post-handoff Final stat" if post_handoff else
                                         "post-retirement Local scan request" if final_local else
                                         "prepublication Final stat" if resume_native_commit else
                                         "folder resume retirement" if resume_retirement else
                                         "rejected-intent config sync" if held_fallback_sync else
                                         "directory Final proof" if directory_final_proof else
                                         "metadata manifest" if same_mount else "artifact proof")
                                pytest.fail(f"native Stage {phase} still owns the controller turn with peer Queue pending")
                        else:
                            work.result(timeout=0.5)
                        if terminal_scan:
                            if reply_pending_during_handoff:
                                assert not retry.done(), "Retry Move acknowledged before exact journal handoff"
                            else:
                                assert retry.result(timeout=1).status_code == 200
                            assert not stage.exists() and final.stat().st_ino == original_inode
                            assert file_id in persist.final_move_succeeded_file_names
                            assert file_id not in ControllerPersist.from_file(persist_path).folder_resume_intents
                            attempt = controller._Controller__native_children.find(file_id)
                            if handed_off:
                                assert (attempt is None) is final_local
                                assert directory_cleanup.is_set()
                                assert retirement_journal.native_pending_names(str(config / "settings.cfg")) == {}
                            else:
                                assert retirement_journal.read(attempt.placement.binding.path)["phase"] == "settled"
                            if resume_local_scan:
                                local_scans = controller._Controller__progressive_local_scan_state
                                assert local_scans.has_root_move_invalidation(pair, name)
                        elif directory_final_proof:
                            assert not retry.done(), "Retry Move replied before its physical proof"
                            assert not stage.exists() and final.stat().st_ino == original_inode
                            assert file_id not in persist.final_move_succeeded_file_names
                            if fallback_final_proof:
                                assert fallback_final_locks == [(False, False, False)]
                            attempt = controller._Controller__native_children.find(file_id)
                            assert attempt is not None and attempt.directory_command is not None
                            assert retirement_journal.read(attempt.placement.binding.path)["phase"] == (
                                "settled" if resume_retirement else "intent"
                            )
                            if resume_retirement:
                                before_commit = ControllerPersist.from_file(persist_path).folder_resume_intents
                                already_retired = resume_native_commit and not native_commit_admission
                                assert before_commit.get(file_id) == (None if already_retired else identity)
                        elif fallback_stage_proof:
                            assert not entered.is_set() and not stage.exists()
                            assert final.stat().st_ino == original_inode
                        elif held_payload:
                            assert not retry.done(), "Retry Move replied before its physical proof"
                            assert final.exists() is final_published
                            assert os.path.samestat(payload, ((retired_claim or stage) / "volume/one.bin").stat())
                            if copy_mount_guard:
                                assert copy_mount_locks == [(False, False, False)]
                        else:
                            assert not retry.done(), "Retry Move replied before its physical proof"
                        for lock in (controller._Controller__work_state_lock, controller._Controller__model_lock,
                                     controller._Controller__command_flow_lock, persist._ControllerPersist__lock):
                            assert lock.acquire(blocking=False), "native Stage operation held a shared lock"
                            lock.release()
                        if not held_payload:
                            for alias in ("incomplete", f"incomplete/{name}/volume/one.bin"):
                                assert controller._reserve_move_attempt(ModelFile.build_file_id(alias, pair)) is None
                        if stop_at_copy_mount_guard or case in ("held-native-payload-stop", "held-native-payload-manifest-stop",
                                                               "held-native-payload-final-sync-stop", "held-native-payload-final-tree-stop"):
                            dequeued.clear()
                            stop = requests.submit(app.post, url.replace("/retry_move/", "/stop/"), expect_errors=True)
                            assert dequeued.wait(1)
                            assert _settle_request(stop, controller.process).status_code == 200
                            assert _settle_request(retry, controller.process).status_code == 409
                            assert not release.is_set()
                            if stop_at_copy_mount_guard and not stage_digest_probe:
                                assert not final.exists() and not list(final_root.glob(".seedsync-publish-*"))
                            if final_published:
                                before = tuple(map(topology, observed_roots))
                        elif case == "held-native-payload-final-sync-replaced":
                            displaced_final = final.with_name("Displaced Final")
                            final.rename(displaced_final)
                            final.mkdir()
                            (final / "foreign.bin").write_bytes(b"outside replacement")
                            before = tuple(map(topology, observed_roots))
                        elif case in ("held-native-payload-final-sync-rewritten", "held-native-payload-final-tree-rewritten"):
                            leaf = final / "volume/one.bin"
                            original = leaf.stat()
                            leaf.write_bytes(b"bad.bin")
                            os.utime(leaf, ns=(original.st_atime_ns, original.st_mtime_ns))
                            assert os.path.samestat(original, leaf.stat()) and leaf.stat().st_ctime_ns != original.st_ctime_ns
                            before = tuple(map(topology, observed_roots))
                        elif case == "held-native-payload-final-sync-stage-artifact":
                            original = stage.stat()
                            (stage / "volume/one.bin.lftp-pget-status").write_bytes(b"new partial")
                            assert stage.stat().st_ctime_ns == original.st_ctime_ns
                            before = tuple(map(topology, observed_roots))
                        elif case == "held-native-payload-late-artifact":
                            original = stage.stat()
                            (stage / "volume/one.bin.lftp").write_bytes(b"new partial")
                            assert stage.stat().st_ctime_ns == original.st_ctime_ns
                            before = tuple(map(topology, observed_roots))
                        elif case == "held-native-payload-replaced-source":
                            leaf = stage / "volume/one.bin"
                            replacement = leaf.with_suffix(".replace")
                            replacement.write_bytes(b"new.bin")
                            os.utime(replacement, ns=(payload.st_atime_ns, payload.st_mtime_ns))
                            replacement.replace(leaf)
                            assert not os.path.samestat(payload, leaf.stat())
                            before = tuple(map(topology, observed_roots))
                        elif case in ("held-native-payload-late-final", "held-native-payload-manifest-late-final"):
                            final.mkdir()
                            (final / "keep.bin").write_bytes(b"external destination")
                            before = tuple(map(topology, observed_roots))
                        elif case in ("held-native-payload-shutdown", "held-native-payload-final-sync-shutdown", "held-native-payload-final-tree-shutdown"):
                            # The fixture pumps a constructed controller; it
                            # never starts the real PTY or scanner children.
                            controller._Controller__started = False
                            controller.exit()
                            assert retry.result(timeout=1).status_code == 503
                            assert not release.is_set()
                            if final_published:
                                before = tuple(map(topology, observed_roots))
                        elif case in ("held-native-payload-final-sync-error", "held-native-payload-final-tree-error",
                                      "held-native-payload-final-tree-after-proof"):
                            before = tuple(map(topology, observed_roots))
                        elif renewing_remote:
                            command, = payload_commands
                            old_token = controller._Controller__scan_authority_tokens["remote"][pair]
                            old_source = builder.get_remote_source_root(file_id)
                            if long_payload:
                                # Advance past the admission deadline after
                                # the native worker owns the payload. Let the
                                # actual HTTP waiter expire independently.
                                command.retry_move_census_deadline = time.monotonic() - 0.1
                                assert retry.result(timeout=2).status_code == 504
                                assert not payload_outcomes and not release.is_set()
                                (remote_root / "Held sibling/keep.bin").write_bytes(b"new unrelated remote bytes")
                            else:
                                remote_leaf = remote / "volume/one.bin"
                                remote_leaf.write_bytes(b"new remote bytes")
                                os.utime(remote_leaf, ns=(1_700_000_020_000_000_000,) * 2)
                            source.run_loop()
                            controller.process()
                            new_token = controller._Controller__scan_authority_tokens["remote"][pair]
                            assert new_token[0] == old_token[0] and new_token[1] > old_token[1]
                            assert (builder.get_remote_source_root(file_id) == old_source) is long_payload
                            assert not payload_outcomes and not release.is_set()
                        if peer_progress:
                            peer_id = ModelFile.build_file_id(peer.name, progress_pair)
                            if not (held_artifact or held_manifest or final_published):
                                peer_url = "/server/command/queue/Peer%20transfer?" + urlencode({"file_id": peer_id})
                                dequeued.clear()
                                started_at = time.monotonic()
                                queue = requests.submit(app.post, peer_url, expect_errors=True)
                                assert dequeued.wait(1), "same-pair folder Queue did not reach admission"
                            assert _settle_request(queue, controller.process).status_code == 200
                            queue_ms = (time.monotonic() - started_at) * 1000
                            if final_published:
                                local.run_loop()
                                controller.process()
                                assert controller._Controller__model.get_file(file_id).state is ModelFile.State.MOVE_FAILED
                                assert file_id not in persist.final_move_succeeded_file_names
                            versions, progress_ms = [], []
                            for transferred in (15, 35, 60):
                                if held_artifact:
                                    peer_leaf = progress_stage / peer.name / "transfer.bin"
                                    peer_leaf.parent.mkdir(exist_ok=True)
                                    peer_leaf.write_bytes(b"x" * transferred)
                                    assert peer_leaf.stat().st_size == transferred
                                job = LftpJobStatus(2, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING,
                                                    peer.name, "", remote_path=str(peer), local_path=str(progress_stage))
                                job.path_pair_id = progress_pair
                                job.total_transfer_state = LftpJobStatus.TransferState(
                                    transferred, 100, transferred, 100, 1,
                                )
                                backend._status_with_private_census.return_value = ([job], True, True)
                                produced = time.monotonic()
                                while time.monotonic() < produced + 1:
                                    if controller._Controller__lftp_owner.status_future is None:
                                        controller._Controller__next_lftp_status_poll_at = datetime.now()
                                    controller.process()
                                    if held_copy_retirement:
                                        scoped = app.get(f"/server/model/v1/pairs/{progress_pair}/roots").json
                                        row, = (record for record in scoped["records"] if record["file_id"] == peer_id)
                                        assert row["path_pair_id"] == progress_pair
                                    else:
                                        scoped = controller.get_model_root_updates(progress_pair, [peer_id])
                                        row = scoped["records"][0]
                                    if row["transferred_size"] == transferred:
                                        versions.append(scoped["model_version"])
                                        progress_ms.append(round((time.monotonic() - produced) * 1000, 1))
                                        break
                                    time.sleep(0.005)
                                else:
                                    pytest.fail(f"same-pair browser model never published {transferred} bytes: "
                                                f"{row}, status polls "
                                                f"{backend._status_with_private_census.call_count}, "
                                                f"accepted {controller._Controller__last_lftp_statuses}")
                                assert (terminal_scan or fallback_stage_proof or stop_at_copy_mount_guard or not retry.done())
                                assert not release.is_set()
                            assert versions[0] < versions[1] < versions[2]
                            print(f"{case}: queue_http_ms={queue_ms:.1f} scoped_progress_ms={progress_ms}")
                        if fallback_status_pending:
                            # The successful peer sample can be followed by a
                            # new poll before the root proof is consumed.
                            owner = controller._Controller__lftp_owner
                            deadline = time.monotonic() + 1
                            while owner.status_future is not None and time.monotonic() < deadline:
                                controller.process()
                            assert owner.status_future is None
                            assert controller._Controller__has_current_lftp_ownership_census()
                            assert [status.file_id for status in controller._Controller__last_lftp_statuses] == [peer_id]
                            inspections = controller._Controller__retry_moves._proofs._work
                            reservations = controller._Controller__move_attempt_reservations
                            proof_work = inspections[file_id]
                            poll_started, poll_release = Event(), Event()
                            peer_status, _, _ = backend._status_with_private_census.return_value
                            resumed_poll = backend._status_with_private_census.return_value
                            if fallback_status_overlap:
                                selected_job = LftpJobStatus(
                                    3, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.QUEUED, name, "",
                                    remote_path=str(remote), local_path=str(stage_root),
                                )
                                selected_job.path_pair_id = pair
                                resumed_poll = ([*peer_status, selected_job], True, True)
                            elif fallback_status_failed:
                                resumed_poll = ([], False, False)

                            def held_peer_poll(**kwargs):
                                poll_started.set()
                                assert poll_release.wait(2), "peer status poll was not released"
                                return resumed_poll

                            backend._status_with_private_census.side_effect = held_peer_poll
                            try:
                                controller._Controller__next_lftp_status_poll_at = datetime.now()
                                controller.process()
                                assert poll_started.wait(1)
                                pending_status = owner.status_future
                                assert pending_status is not None and not pending_status.done()
                                release.set()
                                proof = proof_work.future.result(timeout=1)
                                assert proof is not None and proof.kind.value == "staged" and proof.is_current()
                                assert not proof_work.authority.invalidated.is_set()
                                assert proof_work.authority.target.remote is builder.get_remote_source_root(file_id)
                                controller.process()
                                assert owner.status_future is pending_status
                                assert payload_outcomes == [], payload_outcomes
                                assert inspections[file_id] is proof_work
                                assert reservations[file_id] is proof_work.authority
                                assert proof_work.command is payload_commands[0]
                                assert os.path.samestat(payload, (stage / "volume/one.bin").stat())
                                assert not final.exists() and not fallback_attempts
                            finally:
                                poll_release.set()
                                backend._status_with_private_census.side_effect = None
                                backend._status_with_private_census.return_value = resumed_poll
                        if held_copy_retirement:
                            attempt, = controller._Controller__manual_retry_moves()
                            assert attempt.retirement_admitted is retirement_granted
                            assert not release.is_set()
                            if retirement_granted:
                                conflict = requests.submit(app.post, url.replace("/retry_move/", "/queue/"), expect_errors=True)
                                assert _settle_request(conflict, controller.process).status_code == 409
                                assert not release.is_set()
                                if not retirement_stop:
                                    assert not controller._Controller__path_pair_refresh_requested
                                    assert controller._Controller__path_pair_refresh_generation == generation
                                    assert controller._Controller__deferred_path_pair_refresh is not None
                                    runtime_refresh.assert_not_called()
                                    if cross_peer:
                                        # An unavailable later poll must not keep an admitted,
                                        # physically settled retirement blocking runtime refresh.
                                        guards.enter_context(patch.object(
                                            controller, "_Controller__has_current_lftp_ownership_census", return_value=False,
                                        ))
                            if retirement_stop or retirement_refresh:
                                before = tuple(map(topology, observed_roots))
                                if retirement_stop:
                                    stop = requests.submit(app.post, url.replace("/retry_move/", "/stop/"), expect_errors=True)
                                    assert _settle_request(stop, controller.process).status_code == 200
                                else:
                                    controller.refresh_path_pairs()
                                    with patch.object(controller, "_Controller__replace_path_pair_runtime", return_value=None):
                                        controller.process()
                                if retirement_granted:
                                    assert controller._Controller__manual_retry_moves() == (attempt,)
                                    assert not retry.done()
                                else:
                                    assert _settle_request(retry, controller.process).status_code == 409
                                assert stage.is_dir() and final.is_dir() and not release.is_set()
                        if stage_digest_refresh:
                            prior_generation = controller._Controller__path_pair_refresh_generation
                            controller.refresh_path_pairs()
                            with patch.object(controller, "_Controller__replace_path_pair_runtime", return_value=None):
                                controller.process()
                            assert controller._Controller__path_pair_refresh_generation == prior_generation + 1
                            assert _settle_request(retry, controller.process).status_code == 409
                            assert stage.is_dir() and not final.exists() and not release.is_set()
                        if stage_digest_busy or stage_digest_changed_after:
                            with controller._Controller__work_state_lock:
                                if stage_digest_busy:
                                    rewrite_staged_leaf()
                                release.set()
                                assert stage_digest_busy_observed.wait(1), "the worker waited for the held permit"
                                assert not final.exists()
                                if stage_digest_changed_after:
                                    assert not stage_digest_update.is_set()
                        if stage_digest_mount or stage_digest_parent:
                            digest_namespace_changed.set()
                        if (directory_final_proof or directory_intent_sync or held_fallback_sync or fallback_worker_proof) and not final_local:
                            dequeued.clear()
                            overlapping = requests.submit(
                                app.post, url.replace("/retry_move/", "/queue/"), expect_errors=True,
                            )
                            assert dequeued.wait(1)
                            overlap_response = _settle_request(overlapping, controller.process)
                            assert overlap_response.status_code == 409
                            assert overlap_response.text == "A child move is awaiting durable settlement"
                            assert (terminal_scan or not retry.done()) and not release.is_set()
                        if held_fallback_sync:
                            assert fallback_locks == [(False, False, False)]
                            assert stage.stat().st_ino == original_inode and not final.exists()
                            assert file_id not in persist.final_move_succeeded_file_names
                        if fallback_proof_stop:
                            controller._Controller__pending_completion_file_names.add((name, pair, pair))
                            seed_completion_progress(controller, file_id, publications=_PendingCompletionPublication(
                                ActiveProgressOverlay(100, 100, None, None), (3, "MIRROR"),
                            ))
                            stop = requests.submit(app.post, url.replace("/retry_move/", "/stop/"), expect_errors=True)
                            assert _settle_request(stop, controller.process).status_code == 200
                            assert not release.is_set() and not retry.done()
                        if fallback_proof_refresh:
                            generation = controller._Controller__path_pair_refresh_generation
                            controller.refresh_path_pairs()
                            with patch.object(controller, "_Controller__replace_path_pair_runtime", return_value=None):
                                controller.process()
                            assert controller._Controller__path_pair_refresh_generation == generation + 1
                            assert not release.is_set() and not retry.done()
                        if fallback_proof_timeout:
                            assert retry.result(timeout=2).status_code == 504
                            assert not release.is_set() and not payload_outcomes
                        if same_mount_stop or intent_stop:
                            pre_stop_move_calls = move.call_count
                            dequeued.clear()
                            stop = requests.submit(app.post, url.replace("/retry_move/", "/stop/"), expect_errors=True)
                            assert dequeued.wait(1)
                            assert _settle_request(stop, controller.process).status_code == 200
                            assert _settle_request(retry, controller.process).status_code == 409
                            assert not release.is_set()
                        if same_mount_refresh or intent_refresh or resume_refresh:
                            generation = controller._Controller__path_pair_refresh_generation
                            controller.refresh_path_pairs()
                            assert controller._Controller__path_pair_refresh_generation == generation + 1
                            if resume_refresh:
                                assert not controller._Controller__has_pending_folder_write_admission()
                                before = tuple(map(topology, observed_roots))
                        stop_after_retirement = None
                        if resume_stop:
                            dequeued.clear()
                            stop_after_retirement = requests.submit(
                                app.post, url.replace("/retry_move/", "/stop/"), expect_errors=True,
                            )
                            assert dequeued.wait(1)
                            controller.process()
                            assert not stop_after_retirement.done() and not release.is_set()
                        if handoff_stop:
                            epochs = controller._Controller__transfer_lifecycle_epochs
                            prior_epoch = epochs.get(file_id, 0)
                            controller._Controller__pending_completion_file_names.add((name, pair, pair))
                            seed_completion_progress(controller, file_id, publications=_PendingCompletionPublication(
                                ActiveProgressOverlay(100, 100, None, None), (3, "MIRROR"),
                            ))
                            stop = requests.submit(app.post, url.replace("/retry_move/", "/stop/"), expect_errors=True)
                            assert _settle_request(stop, controller.process).status_code == 200
                            assert epochs[file_id] == prior_epoch + 1
                            assert controller._Controller__is_explicitly_stopped(name, pair)
                            assert not release.is_set()
                        if handoff_refresh:
                            generation = controller._Controller__path_pair_refresh_generation
                            controller.refresh_path_pairs()
                            # Exercise the actual generation cutover without
                            # replacing the mounted fixture's test scanners.
                            with patch.object(controller, "_Controller__replace_path_pair_runtime", return_value=None):
                                controller.process()
                            assert controller._Controller__path_pair_refresh_generation == generation + 1
                            assert not controller._Controller__path_pair_refresh_requested
                            assert not release.is_set()
                        if changed_handoff:
                            assert controller._Controller__model.get_file(file_id).state is not ModelFile.State.DOWNLOADED
                            leaf = final / "volume/one.bin"
                            saved = leaf.stat()
                            os.utime(leaf, ns=(saved.st_atime_ns, saved.st_mtime_ns + 2_000_000_000))
                            assert leaf.stat().st_ino == saved.st_ino
                        if changed_post_handoff:
                            previous = final.stat()
                            os.utime(final, ns=(previous.st_atime_ns, previous.st_mtime_ns + 2_000_000_000))
                            assert final.stat().st_ino == original_inode
                        if resume_changed:
                            leaf = final / "volume/one.bin"
                            previous = leaf.stat()
                            if resume_native_commit:
                                replacement = leaf.with_suffix(".replacement")
                                shutil.copy2(leaf, replacement)
                                replacement.replace(leaf)
                                assert not os.path.samestat(previous, leaf.stat())
                                assert leaf.stat().st_mtime_ns == previous.st_mtime_ns
                            else:
                                os.utime(leaf, ns=(previous.st_atime_ns, previous.st_mtime_ns + 2_000_000_000))
                            before = tuple(map(topology, observed_roots))
                        if native_commit_busy:
                            with persist.state_transaction():
                                release.set()
                                assert busy_commit.wait(1), "native commit waited for the held persistence state"
                                assert file_id not in persist.final_move_succeeded_file_names and not retry.done()
                        if native_commit_busy_stale:
                            with controller._Controller__work_state_lock:
                                release.set()
                                assert busy_commit.wait(1), "native commit waited for the held work state"
                                assert file_id not in persist.final_move_succeeded_file_names and not retry.done()
                                leaf = final / "volume/one.bin"
                                replacement = leaf.with_suffix(".replacement")
                                shutil.copy2(leaf, replacement)
                                replacement.replace(leaf)
                                before = tuple(map(topology, observed_roots))
                        if native_commit_stop:
                            dequeued.clear()
                            stop_after_retirement = requests.submit(
                                app.post, url.replace("/retry_move/", "/stop/"), expect_errors=True,
                            )
                            assert dequeued.wait(1)
                            release.set()
                            assert busy_commit.wait(1), "native commit overtook a queued Stop"
                            assert file_id not in persist.final_move_succeeded_file_names and not retry.done()
                            assert _settle_request(stop_after_retirement, controller.process).status_code == 200
                            before = tuple(map(topology, observed_roots))
                            stop_after_retirement = None
                        if resume_endpoint:
                            controller._Controller__context.config.lftp.remote_port += 1
                            before = tuple(map(topology, observed_roots))
                    finally:
                        release.set()
                        if scan_mutex_held:
                            scan_mutex.release()
                    turn = (controller._Controller__process_commands if (
                        same_mount_refresh or intent_refresh or resume_refresh or resume_endpoint)
                            else controller.process)
                    if resume_native_commit and resume_refresh:
                        with patch.object(controller, "_Controller__consume_path_pair_refresh_request", return_value=None):
                            response = _settle_request(retry, controller.process)
                    else:
                        response = _settle_request(retry, turn)
                    if fallback_status_pending:
                        assert proof_work.command is None and file_id not in inspections
                        assert payload_outcomes == ([409] if fallback_status_rejected else [200])
                        if fallback_status_overlap:
                            assert selected_job in controller._Controller__last_lftp_statuses
                        if fallback_status_failed:
                            assert controller._Controller__lftp_status_poll_retry_active
                    if copy_mount_guard:
                        assert copy_mount_locks == [(False, False, False)]
                    if stage_digest_busy:
                        assert len(stage_digest_attempts) >= 2 and stage_digest_attempts[-1] != stage_digest_attempts[0]
                    if fallback_stage_proof or fallback_worker_proof:
                        assert not fallback_tree_reads
                    if fallback_sync_retry:
                        recovery = controller._Controller__native_children
                        deadline = time.monotonic() + 2
                        while recovery.find(file_id) is not None and time.monotonic() < deadline:
                            controller.process()
                            time.sleep(0.005)
                        assert rejected_fallback_sync.is_set() and recovery.find(file_id) is None
                        assert retirement_journal.native_pending_names(str(config / "settings.cfg")) == {}
                        assert not final.exists() and stage.stat().st_ino == original_inode
                    if held_fallback_sync:
                        recovery = controller._Controller__native_children
                        deadline = time.monotonic() + 2
                        while recovery.find(file_id) is not None and time.monotonic() < deadline:
                            controller.process()
                            time.sleep(0.005)
                        assert recovery.find(file_id) is None
                        assert payload_outcomes == [409 if same_mount_stop else 200]
                        assert retirement_journal.native_pending_names(str(config / "settings.cfg")) == {}
                        if same_mount_stop:
                            assert move.call_count == pre_stop_move_calls
                    if reject_effects:
                        assert effects_rejected.is_set()
                        assert (response.status_code, payload_outcomes) == (200, [200])
                    if retry_handoff_sync:
                        assert config_sync_rejected.is_set()
                        assert (response.status_code, payload_outcomes) == (500, [500])
                    if intent_stop or intent_refresh or fallback_temp or fallback_submount:
                        recovery = controller._Controller__native_children
                        cleanup_deadline = time.monotonic() + 2
                        while recovery.find(file_id) is not None and time.monotonic() < cleanup_deadline:
                            controller._Controller__recover_native_child_renames()
                            time.sleep(0.005)
                        assert recovery.find(file_id) is None
                        assert retirement_journal.native_pending_names(str(config / "settings.cfg")) == {}
                        assert stage.stat().st_ino == original_inode and not final.exists()
                    if check_directory_handoff and not (changed_handoff or fallback_status_rejected):
                        recovery = controller._Controller__native_children
                        cleanup_deadline = time.monotonic() + 2
                        while recovery.find(file_id) is not None and time.monotonic() < cleanup_deadline:
                            controller.process()
                            time.sleep(0.005)
                        assert recovery.find(file_id) is None
                        assert directory_cleanup.is_set() is not retry_handoff_sync
                        assert retirement_journal.native_pending_names(str(config / "settings.cfg")) == {}
                    if fallback_final_proof:
                        assert payload_outcomes == [409 if fallback_proof_stop or fallback_proof_refresh else 200]
                        assert hashlib.sha256((final / "volume/one.bin").read_bytes()).hexdigest() == original_hash
                    if fallback_owned_error:
                        assert payload_outcomes == [500]
                    if handoff_superseded:
                        projected = controller.has_current_process_final_publication(controller._Controller__model.get_file(file_id))
                        assert (response.status_code, projected) == (409, False)
                        assert not stage.exists() and final.stat().st_ino == original_inode
                        assert (final / "volume/one.bin").read_bytes() == b"one.bin"
                    if changed_post_handoff:
                        assert not stage.exists() and final.stat().st_ino == original_inode
                        assert (final / "volume/one.bin").read_bytes() == b"one.bin"
                        assert file_id not in persist.final_move_succeeded_file_names
                        assert controller._Controller__model.get_file(file_id).state is not ModelFile.State.DOWNLOADED
                    if changed_handoff:
                        attempt = controller._Controller__native_children.find(file_id)
                        assert not stage.exists() and final.stat().st_ino == original_inode
                        assert (final / "volume/one.bin").read_bytes() == b"one.bin"
                        assert retirement_journal.read(attempt.placement.binding.path)["phase"] == "settled"
                        assert not directory_cleanup.is_set()
                        assert controller._Controller__model.get_file(file_id).state is not ModelFile.State.DOWNLOADED
                    if resume_retirement:
                        expected_resume = identity if (
                            resume_error or (resume_unconfirmed and (not resume_native_commit or native_commit_admission))
                        ) else None
                        assert persist.folder_resume_intents.get(file_id) == expected_resume
                        assert ControllerPersist.from_file(persist_path).folder_resume_intents.get(file_id) == expected_resume
                    if resume_active_scan:
                        assert scan_request_finished.is_set()
                    if resume_local_scan or local_scan_retry:
                        if resume_local_scan:
                            assert not scan_request_finished.is_set()
                        deadline = time.monotonic() + 2
                        while not late_local_scan_requested.is_set() and time.monotonic() < deadline:
                            controller.process()
                            late_local_scan_requested.wait(0.005)
                        assert late_local_scan_requested.is_set()
                        local.run_loop()
                        controller.process()
                        assert not controller._Controller__progressive_local_scan_state.has_root_move_invalidation(pair, name)
                    if native_commit_busy:
                        assert native_commit_observed[0] is NativeChildStep.WAITING
                        assert native_commit_observed[-1] is NativeChildStep.PUBLISHED
                    if native_commit_stop or native_commit_busy_stale:
                        assert native_commit_observed[0] is NativeChildStep.WAITING
                        assert NativeChildStep.PUBLISHED not in native_commit_observed
                    if stop_after_retirement is not None:
                        assert _settle_request(stop_after_retirement, controller.process).status_code == 200
                    if resume_unconfirmed:
                        assert not stage.exists() and final.stat().st_ino == original_inode
                        assert (final / "volume/one.bin").read_bytes() == b"one.bin"
                        attempt = controller._Controller__native_children.find(file_id)
                        assert retirement_journal.read(attempt.placement.binding.path)["phase"] == "settled"
                    if check_stage_witnesses:
                        print(f"prepared Stage witness scandir observations: {witness_reads}")
                        assert not witness_reads, "prepared Stage admission rebuilt the already captured witness"
                    if check_stage_retry:
                        assert not scans, "known cross-mount Retry Move built an unused native Stage manifest"
                    if long_payload:
                        settlement_deadline = time.monotonic() + 2.0
                        while not payload_outcomes and time.monotonic() < settlement_deadline:
                            controller.process()
                            time.sleep(0.005)
                        assert payload_outcomes == [200]
                    elif renewing_remote:
                        assert payload_outcomes == [409]
                    if case == "held-native-payload-manifest-replaced-scratch":
                        assert replaced_scratch.is_set()
                        assert (displaced / "volume" / "one.bin").read_bytes() == b"one.bin"
            elif altered_after_proof:
                turn = controller._Controller__process_commands
                retry = requests.submit(app.post, url, expect_errors=True)
                try:
                    assert dequeued.wait(1)
                    turn()
                    assert verified.wait(1) and not retry.done()
                    assert controller._reserve_move_attempt(child_id) is None
                    peer_token = controller._reserve_move_attempt(sibling_id)
                    assert peer_token is not None
                    controller._release_move_attempt(sibling_id, peer_token)
                    if case == "deadline-while-held":
                        response = _settle_request(retry, turn)
                        assert not release.is_set()
                    elif case == "shutdown-while-held":
                        controller.exit()
                        response = retry.result(timeout=1)
                        assert not release.is_set()
                    else:
                        stop = None
                        if case == "stop-after-proof":
                            dequeued.clear()
                            stop = requests.submit(app.post, url.replace("/retry_move/", "/stop/"), expect_errors=True)
                            assert dequeued.wait(1)
                        elif case == "refresh-after-proof":
                            controller._Controller__started = True
                            controller.refresh_path_pairs()
                        else:
                            stage.rename(stage.with_name("retained-stage"))
                            (stage / "volume").mkdir(parents=True)
                            before = tuple(map(topology, observed_roots))
                        generation = controller.process_wake_generation()
                        release.set()
                        assert controller.wait_for_process_wake(generation, 1)
                        response = _settle_request(retry, turn)
                        if stop is not None:
                            controller._Controller__started = True
                            controller._Controller__mp_logger = Mock()
                            assert _settle_request(stop, controller.process).status_code == 200
                    assert not controller._Controller__move_attempt_reservations
                finally:
                    release.set()
            else:
                retry = requests.submit(app.post, url, expect_errors=True)
                assert dequeued.wait(1)
                response = _settle_request(retry, controller._Controller__process_commands)
            if aliased_payload:
                move.assert_called_once_with(name, pair)
            elif (same_mount_stop and not held_fallback_sync) or same_mount_refresh or fallback_status_rejected:
                move.assert_not_called()
            elif held_payload:
                assert move.called
            elif case == "verified-staged":
                move.assert_called_once_with(name, pair)
            else:
                move.assert_not_called()
        success = (peer_alias or long_payload or (post_handoff and not changed_post_handoff) or final_local
                   or reject_effects or retry_handoff_sync or fallback_stage_proof or fallback_worker_proof or same_mount_limit
                   or fallback_final_proof or fallback_owned_error
                   or (held_copy_retirement and not (retirement_stop or retirement_refresh))
                   or (copy_mount_guard and not (late_copy_mount or stop_at_copy_mount_guard or stage_digest_changed_before
                                                 or stage_digest_changed_after or stage_digest_busy or stage_digest_refresh
                                                 or stage_digest_mount or stage_digest_parent))
                   or (held_fallback_sync and not same_mount_stop) or case in (
            "empty-scaffold", "absent-scaffold", "expired-idle", "unrelated-owner", "verified-staged",
            "held-native-proof", "held-native-payload", "held-native-payload-manifest",
            "held-native-payload-artifact-proof",
            "held-native-payload-same-mount-same-pair", "held-native-payload-same-mount-cross-pair",
            "held-native-payload-same-mount-fallback",
            "held-native-payload-same-mount-fallback-status-pending",
            "held-native-payload-same-mount-final-proof", "held-native-payload-same-mount-final-proof-cross-pair",
            "held-native-payload-same-mount-final-proof-binding", "held-native-payload-same-mount-final-proof-binding-cross-pair",
            "held-native-payload-same-mount-final-proof-retirement",
            "held-native-payload-same-mount-final-proof-retirement-cross-pair",
            "held-native-payload-same-mount-final-proof-retirement-stop",
            "held-native-payload-same-mount-final-proof-retirement-error",
            "held-native-payload-same-mount-final-proof-retirement-active-scan",
            "held-native-payload-same-mount-final-proof-retirement-active-scan-cross-pair",
            "held-native-payload-same-mount-final-proof-retirement-active-scan-error",
            "held-native-payload-same-mount-final-proof-retirement-local-scan",
            "held-native-payload-same-mount-final-proof-retirement-local-scan-cross-pair",
            "held-native-payload-same-mount-final-proof-retirement-native-commit",
            "held-native-payload-same-mount-final-proof-retirement-native-commit-cross-pair",
            "held-native-payload-same-mount-final-proof-retirement-native-commit-busy",
            "held-native-payload-same-mount-intent-sync", "held-native-payload-same-mount-intent-sync-cross-pair",
            "held-native-payload-manifest-fallback", "held-native-payload-manifest-stage-retry",
            "held-native-payload-final-sync", "held-native-payload-final-tree",
            "held-native-payload-final-tree-stage-witnesses",
            "held-native-payload-final-tree-no-legacy-claims",
        ))
        if force_fallback or same_mount_fallback:
            assert fallback_attempts == ([] if fallback_intent_stop or fallback_status_rejected else [str(final)])
        if fallback_to_copy:
            assert owned_rejections == [str(final)]
        if mismatch_receipt:
            assert mismatched_receipt.is_set()
            assert stage.is_dir(), f"Retry Move returned {response.status_code} and retired Stage"
        if peer_alias:
            assert fallback_observations == [True]
        if case in ("shutdown-while-held", "held-native-payload-shutdown", "held-native-payload-final-sync-shutdown", "held-native-payload-final-tree-shutdown"):
            assert (response.status_code, response.text) == (503, "Move retry outcome unavailable during shutdown")
        elif changed_handoff or changed_post_handoff or retry_handoff_sync or fallback_sync_retry or fallback_owned_error:
            assert (response.status_code, response.text) == (500, "Final move failed")
        elif long_payload or fallback_proof_timeout:
            assert (response.status_code, response.text) == (504, "Operation timed out")
        elif fallback_proof_stop or fallback_proof_refresh:
            assert (response.status_code, response.text) == (409, "Move retry is temporarily unavailable")
        elif resume_native_commit and not native_commit_admission and (resume_changed or native_commit_busy_stale):
            assert (response.status_code, response.text) == (500, "Final move failed")
        elif (aliased_payload or mismatch_receipt or fallback_submount or late_copy_mount or stage_digest_changed_after
              or stage_digest_mount or case in (
                "held-native-payload-copy-failure", "held-native-payload-manifest-fallback-foreign-final",
                "held-native-payload-final-sync-error", "held-native-payload-final-sync-rewritten",
                "held-native-payload-final-sync-stage-artifact", "held-native-payload-final-tree-error",
                "held-native-payload-final-tree-rewritten", "held-native-payload-final-tree-after-proof",
                "held-native-payload-same-mount-late-final",
        )):
            assert (response.status_code, response.text) == (500, "Final move failed")
        elif held_payload and not success:
            assert response.status_code == 409
        else:
            assert (response.status_code, response.text) == ((200, "Move retry completed") if success else
                                                            (409, "Final move requires current collision-free coverage"))
        if held_payload:
            cleanup_deadline = time.monotonic() + 2
            while list(final_root.glob(".seedsync-publish-*")) and time.monotonic() < cleanup_deadline:
                time.sleep(0.005)
            assert not list(final_root.glob(".seedsync-publish-*"))
            reservations = controller._Controller__move_attempt_reservations
            assert set(reservations) <= ({file_id} if unresolved_fallback or resume_unconfirmed or changed_handoff else set())
        if final_published and not success and not (retirement_granted and retirement_stop):
            assert (stage / "volume/one.bin").read_bytes() == b"one.bin"
            assert file_id not in persist.final_move_succeeded_file_names
            if case == "held-native-payload-final-sync-replaced":
                assert (displaced_final / "volume/one.bin").read_bytes() == b"one.bin"
                assert (final / "foreign.bin").read_bytes() == b"outside replacement"
            if case in ("held-native-payload-final-sync-rewritten", "held-native-payload-final-tree-rewritten",
                        "held-native-payload-final-tree-after-proof"):
                assert (final / "volume/one.bin").read_bytes() == b"bad.bin"
            if case == "held-native-payload-final-sync-stage-artifact":
                assert (stage / "volume/one.bin.lftp-pget-status").read_bytes() == b"new partial"
                assert (final / "volume/one.bin").read_bytes() == b"one.bin"
        if held_payload and success:
            assert not stage.exists()
            assert (final / "volume/one.bin").read_bytes() == b"one.bin"
            assert (final / "volume/two.bin").read_bytes() == b"two.bin"
            if held_artifact:
                assert (final / "volume/one.bin.lftp").read_bytes() == b"ordinary .lftp payload"
            if force_fallback:
                assert (final / "top-level.bin").read_bytes() == b"another root entry"
            assert file_id in persist.final_move_succeeded_file_names
            if retirement_granted:
                assert tuple(hashlib.sha256((final / "volume" / leaf).read_bytes()).digest()
                             for leaf in ("one.bin", "two.bin")) == stage_hashes
            if retirement_claim_sync:
                assert retired_claim is not None and not retired_claim.exists()
            if same_mount:
                assert (final.stat().st_ino == original_inode) is not fallback_to_copy
                if not fallback_to_copy:
                    assert native_reads == ([(True, True)] if same_mount_limit else [])
        elif retirement_granted and retirement_stop:
            assert not stage.exists() and (final / "volume/one.bin").read_bytes() == b"one.bin"
            assert file_id not in persist.final_move_succeeded_file_names
        elif stage_digest_changed_after:
            assert stage_digest_update.is_set()
            assert topology(stage) == before[0]
            assert (stage / "volume/one.bin").read_bytes() == b"new.bin"
            assert (final / "volume/one.bin").read_bytes() == b"one.bin"
            assert file_id not in persist.final_move_succeeded_file_names
            print(f"{case}: HTTP {response.status_code}, exact newer Stage retained, copied Final visible, no completion", flush=True)
        elif changed_handoff or changed_post_handoff or handoff_superseded:
            assert (file_id in persist.final_move_succeeded_file_names) is changed_handoff
        elif case == "verified-staged":
            assert not stage.exists() and (final / "volume/one.bin").read_bytes() == b"one.bin"
            assert (final / "volume/two.bin").read_bytes() == b"two.bin"
            assert (local_extra / "keep.bin").read_bytes() == b"historic local-only content"
            assert file_id in persist.final_move_succeeded_file_names
        else:
            if case == "held-native-payload-manifest-atomic-mismatched-receipt":
                # Atomic rename occurred. Final verification must still refuse
                # completion and keep the original Stage tree in custody.
                assert before[0] == topology(stage)
                assert (final / "volume/one.bin").read_bytes() == b"one.bin"
            else:
                assert before == tuple(map(topology, observed_roots))
            assert persist.downloaded_timestamps[file_id] == existing_time
            assert file_id not in persist.final_move_succeeded_file_names
            if case == "held-native-payload-late-artifact":
                assert not final.exists() and (stage / "volume/one.bin.lftp").read_bytes() == b"new partial"
            if same_mount_refresh:
                assert retirement_journal.native_pending_names(str(config / "settings.cfg")) == {}
            if same_mount and not (same_mount_stop or same_mount_refresh):
                assert not native_reads
                if unresolved_fallback:
                    assert not final.exists() and stage.is_dir()
                    pending = controller._Controller__native_children.find(file_id)
                    assert pending is not None and pending.placement is not None
                    assert retirement_journal.read(pending.placement.binding.path)["phase"] == "intent"
                elif same_mount_status:
                    assert not final.exists() and (stage / "volume/one.bin.lftp-pget-status").is_file()
                elif same_mount_late_leaf:
                    assert not final.exists() and (stage / "volume/two.bin").read_bytes() == b"bad.bin"
                elif case.endswith("-late-artifact") or fallback_temp:
                    assert late_arrived.is_set()
                    assert not final.exists() and (stage / "volume/two.bin.lftp").read_bytes() == b"late temporary payload"
                elif case.endswith("-late-final"):
                    assert late_arrived.is_set()
                    assert (final / "foreign").read_bytes() == b"untouched external destination"
        if stage_digest_changed_before or stage_digest_busy:
            assert stage_digest_update.is_set()
            assert (stage / "volume/one.bin").read_bytes() == b"new.bin" and not final.exists()
            print(f"{case}: HTTP {response.status_code}, exact newer Stage retained, Final absent", flush=True)
        assert persist.stopped_file_names == {file_id, sibling_id}
        assert persist.move_failure_counts == ({sibling_id: count} if success else {file_id: count, sibling_id: count})
        assert file_id in persist.downloaded_file_names
        if peer_progress:
            backend.queue.assert_called_once()
        else:
            backend.queue.assert_not_called()
        if success:
            updater.update()
            current = controller._Controller__model.get_file(file_id)
            assert current.state is ModelFile.State.DOWNLOADED and current.explicitly_stopped
    finally:
        proofs = getattr(locals().get("controller"), "_Controller__completed_root_retries", None)
        if proofs is not None:
            proofs.close()
        if "controller" in locals() and controller._Controller__lftp_owner._executor is not None:
            controller._Controller__lftp_owner._executor.shutdown(wait=True)
        if "controller" in locals() and getattr(controller, "_Controller__folder_queue_writer", None) is not None:
            controller._Controller__close_folder_queue_writes()
        fixture.tearDown()
        fixture.doCleanups()


@pytest.mark.skipif(os.name != "posix", reason="needs Linux scanner authority")
@pytest.mark.parametrize("case", [
    "current", "peer-scan", "missing-proof", "expired-proof", "scan-advanced-at-publication",
    "overlap-during-selected-coverage", "empty-leaf", "changed-final",
    "stopped", "active-child", "late-staged-leaf", "hidden-stage-link",
])
def test_partial_local_scope_retains_selected_final_for_normal_retry(case, monkeypatch):
    fixture = controller_tests.TestControllerHandler()
    fixture.setUp()
    try:
        controller, _, app = fixture._build_real_authority_controller_composition()
        del controller.get_model_file_command_identities
        del controller.get_model_summary
        controller._Controller__model = Model()
        controller._Controller__model_lock = RLock()
        builder = controller._Controller__model_builder
        builder.set_base_logger(controller.logger)
        updater = controller._Controller__updater
        pair, peer = "pair-a", "peer"
        name = "Already finalized"
        file_id = ModelFile.build_file_id(name, pair)
        sibling_id = ModelFile.build_file_id("Held sibling", pair)
        final_root, remote_root, stage_root, peer_root = (
            Path(fixture.temp_dir) / name for name in ("final", "remote", "stage", "peer")
        )
        paths = controller._Controller__path_pairs_by_id[pair]
        paths.enabled = True
        paths.local_path, paths.remote_path = str(final_root), str(remote_root)
        controller._Controller__path_pair_staging_paths[pair] = str(stage_root)
        final, remote, stage = (root / name for root in (final_root, remote_root, stage_root))
        stamp = 1_700_000_000_000_000_000
        for root in (final, remote, stage):
            (root / "volume/nested").mkdir(parents=True)
        for root in (final, remote):
            leaf = root / "volume/nested/payload.bin"
            leaf.write_bytes(b"complete contents")
            mtime = stamp + 5_000_000_000 if root == final and case == "changed-final" else stamp
            os.utime(leaf, ns=(mtime, mtime))
        (final / "historic.bin").write_bytes(b"historic local-only content")
        (final_root / "Held sibling").mkdir()
        if case == "empty-leaf":
            (stage / "volume/nested/zero.bin").touch()
        elif case == "hidden-stage-link":
            (stage / "volume/nested/linked").symlink_to(final / "volume", target_is_directory=True)
        os.utime(final, ns=(stamp, stamp))
        os.utime(remote, ns=(stamp + 10_000_000_000,) * 2)
        unreadable = final_root / ".Trash"
        unreadable.mkdir()
        peer_root.mkdir()
        scan_directory = os.scandir

        def scandir(path):
            if not isinstance(path, int) and os.fsdecode(path) == str(unreadable):
                raise PermissionError(errno.EACCES, os.strerror(errno.EACCES), str(unreadable))
            return scan_directory(path)

        monkeypatch.setattr(os, "scandir", scandir)

        def process(scanner):
            runner = ScannerProcess(scanner, interval_in_ms=0, verbose=False)
            fixture.addCleanup(runner.close_queues)
            return runner

        local = process(MultiPathLocalScanner([
            LocalScanner(str(final_root), use_temp_file=True, staging_path=str(stage_root), path_pair_id=pair),
            LocalScanner(str(peer_root), use_temp_file=True, path_pair_id=peer),
        ]))
        remote_scan = process(MultiPathLocalScanner([
            LocalScanner(str(remote_root), use_temp_file=False, path_pair_id=pair),
        ]))
        active_tree = MultiPathActiveScanner({pair: str(stage_root)}, use_temp_file=True)
        fixture.addCleanup(active_tree.close)
        active = process(active_tree)
        controller._Controller__local_scan_process = local
        controller._Controller__remote_scan_process = remote_scan
        controller._Controller__active_scan_process = active
        fixture.addCleanup(controller._Controller__shutdown_collision_compare_worker)
        persist = controller._Controller__persist
        count = Controller._Controller__MAX_MOVE_FAILURES
        persist.stopped_file_names.add(sibling_id)
        persist.downloaded_file_names.add(file_id)
        persist.move_failure_counts[file_id] = count
        builder.set_stopped_files(persist.stopped_file_names)
        builder.set_downloaded_files(persist.downloaded_file_names)
        builder.set_move_failed_files({file_id})
        backend = Lftp.__new__(Lftp)
        backend._Lftp__last_status_poll_healthy = True
        backend._Lftp__net_socket_buffer = ""
        backend._status_with_private_census = Mock(return_value=([], True, True))
        backend.queue = Mock()
        controller._Controller__lftp = backend
        controller._Controller__next_lftp_status_poll_at = datetime.now()
        remote_scan.run_loop()
        local.run_loop()
        updater.update()
        controller._Controller__lftp_owner.status_future.result(timeout=3)
        for _ in range(5):
            updater.update()
        assert pair not in controller._Controller__reconciled_local_path_pair_ids
        assert pair in controller._Controller__reconciled_remote_path_pair_ids
        assert controller._has_current_complete_lftp_membership(controller._Controller__last_lftp_statuses)
        selected = controller._Controller__model.get_file(file_id)
        assert selected.state is ModelFile.State.MOVE_FAILED and not selected.explicitly_stopped
        proof = controller._Controller__current_local_root_scan_proof(selected)
        assert proof is not None
        _, _, selected_generation = proof
        if case == "peer-scan":
            local.prioritize_scan(peer)
            local.run_loop()
            assert local.generation > selected_generation
            assert local.root_scan_authority_snapshot(pair)[2] <= selected_generation
        elif case == "expired-proof":
            local.prioritize_scan(pair)
            local.run_loop()
            assert local.root_scan_authority_snapshot(pair)[2] > selected_generation
            local.pop_results()

        active_tree.set_active_files([(name, pair, "Selected scope")])
        active.run_loop()
        with patch.object(builder, "build_model", wraps=builder.build_model) as render:
            updater.update()
        overlay = builder._ModelBuilder__active_files[file_id]
        assert overlay.is_staging and overlay.is_dir and overlay.size == 0
        assert len(tuple(overlay.iter_children())) == 1
        raw_local = next(root for root in builder.local_source_roots_snapshot() if root.name == name)
        raw_remote = builder.get_remote_source_root(file_id)
        assert builder._ModelBuilder__remote_indicates_newer_content(raw_local, raw_remote)
        if case == "missing-proof":
            builder.adopt_local_root_scan_sources({})
        elif case == "empty-leaf":
            child, = overlay.iter_children()
            nested, = child.iter_children()
            leaf, = nested.iter_children()
            assert leaf.name == "zero.bin" and not leaf.is_dir and leaf.size == 0
        elif case == "stopped":
            builder.set_stopped_files({file_id, sibling_id})
        elif case == "active-child":
            status = LftpJobStatus(1, LftpJobStatus.Type.GET, LftpJobStatus.State.RUNNING,
                                   name + "/volume/nested/payload.bin", "")
            status.path_pair_id = pair
            builder.set_lftp_statuses([status])
        scope_token = local.root_scan_authority_snapshot(pair)
        authority = {
            "local_scan_session": scope_token[0],
            "local_scan_generation": scope_token[1],
            "reconciled_remote_path_pair_ids": {pair},
            "local_scan_scope_tokens": {pair: scope_token},
        }
        retained = case in (
            "current", "peer-scan", "scan-advanced-at-publication", "overlap-during-selected-coverage",
            "late-staged-leaf", "hidden-stage-link",
        )
        if case in ("current", "peer-scan"):
            page = app.get(f"/server/model/v1/pairs/{pair}/roots").json
            row = next(item for item in page["records"] if item["file_id"] == file_id)
            assert row["complete_local_coverage"]
            assert row["local_size"] == len(b"complete contentshistoric local-only content")
            if case == "peer-scan":
                # The peer scan selects a full candidate, which must use the
                # earlier selected-root proof despite a higher global generation.
                assert any(call.kwargs.get("local_scan_scope_tokens", {}).get(pair) == scope_token
                           for call in render.call_args_list)
        assert builder.has_complete_local_coverage(file_id, **authority) is retained
        assert not builder.has_complete_local_coverage(file_id)
        if case in ("missing-proof", "expired-proof"):
            assert controller._Controller__current_local_root_scan_proof(selected) is None
        assert stage.is_dir()
        if case == "late-staged-leaf":
            (stage / "late.bin").touch()
        original = {path: path.stat() for path in final.rglob("*")}
        enqueue = controller.queue_command

        dequeued = Event()

        def enqueue_only(command):
            enqueue(command)
            dequeued.set()

        controller.queue_command = enqueue_only
        publication_check = nullcontext()
        scan_advanced = Event()
        selected_reads = []
        if case == "scan-advanced-at-publication":
            current = controller_module.RootProof.is_current
            controller_thread = get_ident()

            def advance_after_native_witness(receipt):
                result = current(receipt)
                if get_ident() == controller_thread:
                    assert result
                    local.prioritize_scan(pair)
                    local.run_loop()
                    assert local.root_scan_authority_snapshot(pair)[2] > selected_generation
                    scan_advanced.set()
                return result

            publication_check = patch.object(controller_module.RootProof, "is_current", advance_after_native_witness)
        elif case == "overlap-during-selected-coverage":
            coverage = builder.has_complete_local_coverage

            def enqueue_overlap_after_coverage(target_id, **kwargs):
                result = coverage(target_id, **kwargs)
                if target_id == file_id and kwargs.get("local_scan_session") is not None:
                    selected_reads.append(result)
                    if len(selected_reads) == 2:
                        child = ModelFile.build_file_id(name + "/pending-child", pair)
                        enqueue(Controller.Command(Controller.Command.Action.VALIDATE, child))
                return result

            publication_check = patch.object(builder, "has_complete_local_coverage", enqueue_overlap_after_coverage)
        with publication_check, patch.object(
                controller, "_Controller__path_pair_busy_file_ids_locked",
                wraps=controller._Controller__path_pair_busy_file_ids_locked,
        ) as owner_reads, ThreadPoolExecutor(max_workers=1) as requests:
            url = "/server/command/retry_move/Already%20finalized?" + urlencode({"file_id": file_id})
            retry = requests.submit(app.post, url, expect_errors=True)
            assert dequeued.wait(1)
            response = _settle_request(retry, controller._Controller__process_commands)
        moved = case in ("current", "peer-scan")
        assert response.status_code == (200 if moved else 409)
        if case == "current":
            # One overlap scan to dispatch the proof and one to consume it.
            assert sum(call.args == (pair, file_id) and "ignored_move_attempt" in call.kwargs
                       for call in owner_reads.call_args_list) == 2
        if case == "scan-advanced-at-publication":
            assert scan_advanced.is_set()
        if case == "overlap-during-selected-coverage":
            assert selected_reads == [True, True]
        for path, before in original.items():
            after = path.stat()
            assert (after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns) == (
                before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns,
            )
        assert persist.stopped_file_names == {sibling_id}
        assert (file_id in persist.move_failure_counts) is not moved
        assert stage.exists() is not moved
        backend.queue.assert_not_called()
        if moved:
            updater.update()
            current = controller._Controller__model.get_file(file_id)
            assert current.state is ModelFile.State.DOWNLOADED and not current.explicitly_stopped
    finally:
        proofs = getattr(locals().get("controller"), "_Controller__completed_root_retries", None)
        if proofs is not None:
            proofs.close()
        if "controller" in locals() and controller._Controller__lftp_owner._executor is not None:
            controller._Controller__lftp_owner._executor.shutdown(wait=True)
        fixture.tearDown()
        fixture.doCleanups()
