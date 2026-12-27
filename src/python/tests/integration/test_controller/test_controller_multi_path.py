# Copyright 2026, SeedSync Contributors, All rights reserved.

import inspect
import json
import logging
import os
import shutil
import stat
import sys
import tempfile
import unittest
import shlex
import time
from concurrent.futures import Future, ThreadPoolExecutor, TimeoutError
from contextlib import ExitStack, contextmanager
from datetime import datetime
from pathlib import Path
from multiprocessing.process import BaseProcess
from threading import Event, Thread
from unittest.mock import MagicMock, PropertyMock, patch
from urllib.parse import quote, urlencode
from wsgiref.util import setup_testing_defaults
from zipfile import ZipFile

import pytest
from webtest import TestApp as WebTestApp

from common import Args, Config, Context, Status, overrides
from common.breadcrumb_trace import BreadcrumbTraceCollector, opaque_trace_correlation
from common.path_pair import PathPair, PathPairManager
from controller import AutoQueuePersist, Controller, ControllerJob, ControllerPersist, collision_claim, placement_publication
from controller.folder_commands import FolderResumeStore
from controller.folder_commands import FolderWriteAuthority
from controller.queue_collision_admission import QueueCollisionAdmission
from controller.controller import ControllerError, _LftpOperation
from controller.model_query import model_scope_id
from controller.delete.delete_process import DeleteLocalProcess
from controller.queue_admission import QueueStagingPlan, StagingQueueGuard
from controller.queue_collision import CollisionRefusal, QueueCollisionBatch
from controller.scan import ScannerProcess
from lftp import Lftp, LftpJobStatus
from model import ModelError, ModelFile
from tests.utils import TestUtils, requires_live_ssh
from transfer import RcloneTransferBackend
from web import WebAppBuilder
from web.auth_store import ApiKeyStore


pytestmark = pytest.mark.timeout(30)

@requires_live_ssh
class TestControllerMultiPath(unittest.TestCase):
    __KEEP_FILES = False

    @overrides(unittest.TestCase)
    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="test_controller_multi_path_")
        TestUtils.chmod_from_to(self.temp_dir, tempfile.gettempdir(), 0o775)

        self.remote_movies = os.path.join(self.temp_dir, "remote_movies")
        self.remote_tv = os.path.join(self.temp_dir, "remote_tv")
        self.local_movies = os.path.join(self.temp_dir, "local_movies")
        self.local_tv = os.path.join(self.temp_dir, "local_tv")
        self.work_dir = os.path.join(self.temp_dir, "work")
        for path in (
            self.remote_movies,
            self.remote_tv,
            self.local_movies,
            self.local_tv,
            self.work_dir,
        ):
            os.mkdir(path)

        self.duplicate_name = "dup"
        self.movies_pair_id = "movies"
        self.tv_pair_id = "tv"

        self._write_file(self.remote_movies, self.duplicate_name, 1024)
        self._write_file(self.remote_tv, self.duplicate_name, 2048)
        self._allow_group_access(self.remote_movies)
        self._allow_group_access(self.remote_tv)

        local_script_path = os.path.abspath(
            os.path.join(os.path.dirname(os.path.realpath(__file__)), "..", "..", "..", "scan_fs.py")
        )
        self.local_scanfs_dir = os.path.join(self.temp_dir, "scanfs_local")
        self.remote_scanfs_dir = os.path.join(self.temp_dir, "scanfs_remote")
        os.makedirs(self.local_scanfs_dir, exist_ok=True)
        os.makedirs(self.remote_scanfs_dir, exist_ok=True)
        os.chmod(self.remote_scanfs_dir, 0o775)
        self.local_scanfs_path = os.path.join(self.local_scanfs_dir, "scanfs")
        with open(self.local_scanfs_path, "w") as handle:
            handle.write("#!/bin/sh\n")
            handle.write("/usr/bin/env python3 {} \"$@\"".format(shlex.quote(local_script_path)))
        os.chmod(self.local_scanfs_path, 0o775)

        ctx_args = Args()
        ctx_args.local_path_to_scanfs = self.local_scanfs_path

        config_dict = {
            "General": {
                "debug": "True",
                "verbose": "True",
            },
            "Lftp": {
                "remote_address": "localhost",
                "remote_username": "seedsynctest",
                "remote_password": "seedsyncpass",
                "remote_port": 22,
                "remote_path": self.remote_movies,
                "local_path": self.local_movies,
                "remote_path_to_scan_script": self.remote_scanfs_dir,
                "use_ssh_key": "True",
                "num_max_parallel_downloads": "1",
                "num_max_parallel_files_per_download": "3",
                "num_max_connections_per_root_file": "4",
                "num_max_connections_per_dir_file": "4",
                "num_max_total_connections": "12",
                "use_temp_file": "False",
                "rate_limit": "0",
                "net_socket_buffer": "512K",
            },
            "Controller": {
                "interval_ms_remote_scan": "100",
                "interval_ms_local_scan": "100",
                "interval_ms_downloading_scan": "100",
                "extract_path": "/unused/path",
                "use_local_path_as_extract_path": True,
            },
            "Web": {
                "port": "8800",
            },
            "AutoQueue": {
                "enabled": "False",
                "patterns_only": "True",
                "auto_extract": "False",
            },
        }

        self.logger = logging.getLogger("{}.{}".format(self.__class__.__name__, id(self)))
        self.logger_handler = logging.StreamHandler(sys.stdout)
        self.logger_handler.setFormatter(logging.Formatter("%(asctime)s - %(levelname)s - %(name)s - %(message)s"))
        self.logger.addHandler(self.logger_handler)
        self.logger.setLevel(logging.DEBUG)

        path_pair_manager = PathPairManager(self.temp_dir)
        path_pair_manager.load()
        path_pair_manager.collection.add_pair(
            PathPair(
                id=self.movies_pair_id,
                name="Movies",
                remote_path=self.remote_movies,
                local_path=self.local_movies,
                enabled=True,
                auto_queue=False,
            )
        )
        path_pair_manager.collection.add_pair(
            PathPair(
                id=self.tv_pair_id,
                name="TV",
                remote_path=self.remote_tv,
                local_path=self.local_tv,
                enabled=True,
                auto_queue=False,
            )
        )

        self.context = Context(
            logger=self.logger,
            web_access_logger=self.logger,
            config=Config.from_dict(config_dict),
            args=ctx_args,
            status=Status(),
            path_pair_manager=path_pair_manager,
        )
        self.controller_persist = ControllerPersist()
        self.controller = None

        remote_timestamp_patch = patch("model.file.ModelFile.remote_modified_timestamp", new_callable=PropertyMock)
        self.addCleanup(remote_timestamp_patch.stop)
        remote_timestamp_patch.start().return_value = None
        local_timestamp_patch = patch("model.file.ModelFile.local_modified_timestamp", new_callable=PropertyMock)
        self.addCleanup(local_timestamp_patch.stop)
        local_timestamp_patch.start().return_value = None

    @overrides(unittest.TestCase)
    def tearDown(self):
        if self.controller:
            self.controller.exit()
        self.logger.removeHandler(self.logger_handler)
        if not TestControllerMultiPath.__KEEP_FILES:
            shutil.rmtree(self.temp_dir)

    @staticmethod
    def _write_file(parent_dir: str, filename: str, size: int):
        with open(os.path.join(parent_dir, filename), "wb") as handle:
            handle.write(bytearray([0xFF] * size))

    @staticmethod
    def _allow_group_access(dir_path: str):
        st_mode = os.stat(dir_path).st_mode
        os.chmod(dir_path, st_mode | stat.S_IWGRP)
        for root, dirs, files in os.walk(dir_path):
            for name in dirs:
                child_path = os.path.join(root, name)
                os.chmod(child_path, os.stat(child_path).st_mode | stat.S_IWGRP)
            for name in files:
                child_path = os.path.join(root, name)
                os.chmod(child_path, os.stat(child_path).st_mode | stat.S_IWGRP)

    def _start_controller(self):
        self.controller = Controller(self.context, self.controller_persist)
        self.controller.start()

    def test_queue_collision_mount_walk_allows_same_pair_peer_and_refuses_changed_remote(self):
        self._exercise_queue_collision_mount_walk(self.movies_pair_id, "stale-source")

    def test_queue_collision_mount_walk_rechecks_a_later_final_leaf(self):
        self._exercise_queue_collision_mount_walk(self.tv_pair_id, "stale-final")

    def test_queue_collision_mount_walk_cannot_prepare_in_a_substituted_stage_root(self):
        self._exercise_queue_collision_mount_walk(self.tv_pair_id, "root-link")

    def test_queue_collision_mount_walk_allows_cross_pair_peer_and_stop(self):
        self._exercise_queue_collision_mount_walk(self.tv_pair_id, "stop")

    def test_queue_collision_mount_walk_rejoins_for_one_native_send(self):
        self._exercise_queue_collision_mount_walk(self.tv_pair_id, "complete")

    def test_duplicate_queue_joins_held_collision_mount_walk_for_one_native_send(self):
        self._exercise_queue_collision_mount_walk(self.tv_pair_id, "complete", duplicate=True)

    def test_queue_collision_mount_walk_records_preflight_without_changing_send(self):
        self._exercise_queue_collision_mount_walk(self.tv_pair_id, "complete", trace_mode="enabled")

    def test_duplicate_queue_collision_mount_walk_survives_raising_preflight_trace(self):
        self._exercise_queue_collision_mount_walk(self.tv_pair_id, "complete", duplicate=True, trace_mode="raising")

    def test_native_duplicate_queue_completes_when_callback_trace_emission_raises(self):
        self._exercise_queue_collision_mount_walk(self.tv_pair_id, "complete", duplicate=True, trace_mode="callback")

    def test_queue_child_collision_mount_walk_rejoins_for_one_native_send(self):
        self._exercise_queue_collision_mount_walk(self.tv_pair_id, "complete", child=True)

    def test_queue_child_collision_mount_walk_yields_to_ancestor_stop(self):
        self._exercise_queue_collision_mount_walk(self.tv_pair_id, "stop", child=True)

    def test_queue_complete_folder_collision_mount_walk_rejoins_for_one_native_send(self):
        self._exercise_queue_collision_mount_walk(self.tv_pair_id, "complete", terminalizable=True)

    def test_queue_legacy_collision_mount_walk_rejoins_for_one_native_send(self):
        self.context.path_pair_manager = None
        self._exercise_queue_collision_mount_walk(None, "complete")

    def test_queue_legacy_bracket_named_collision_mount_walk_yields_to_stop(self):
        self.context.path_pair_manager = None
        self._exercise_queue_collision_mount_walk(None, "stop", name="[collision-root")

    def test_queue_collision_mount_walk_ignores_same_named_stop_in_other_pair(self):
        self._exercise_queue_collision_mount_walk(self.tv_pair_id, "other-pair-stop")

    def test_queue_collision_cross_device_mount_walk_releases_the_drain(self):
        if not Path("/dev/shm").is_dir() or Path("/dev/shm").stat().st_dev == Path(self.local_movies).stat().st_dev:
            self.skipTest("requires writable Stage and Final on separate devices")
        with tempfile.TemporaryDirectory(dir="/dev/shm") as staging:
            self.context.config.lftp.staging_path = staging
            self._exercise_queue_collision_mount_walk(self.tv_pair_id, "complete", cross_device=True)

    def _exercise_queue_collision_mount_walk(self, peer_pair, outcome, *, cross_device=False, child=False,
                                             terminalizable=False, name="collision-root", duplicate=False, trace_mode=None):
        pair, peer_name = self.movies_pair_id if peer_pair is not None else None, "independent-root"
        leaf_name = "retained.bin"
        selected = f"{name}/{leaf_name}" if child else name
        root_id = ModelFile.build_file_id(name, pair)
        selected_id, peer_id = ModelFile.build_file_id(selected, pair), ModelFile.build_file_id(peer_name, peer_pair)
        other_stop = outcome == "other-pair-stop"
        stop_at_rejoin = other_stop or outcome == "stop"
        success = other_stop or outcome == "complete"
        stop_id = ModelFile.build_file_id(name, peer_pair) if other_stop else root_id
        peer_remote, peer_local = ((self.remote_movies, self.local_movies) if peer_pair == pair
                                  else (self.remote_tv, self.local_tv))
        stage_stamp = 1_700_000_000_000_000_000
        retained = b"selected native collision"
        peer_size = 1024 * 1024
        self.context.config.lftp.rate_limit = 512 * 1024
        self.context.config.lftp.num_max_parallel_downloads = 2
        self.context.config.lftp.num_max_connections_per_dir_file = 1
        self.context.config.controller.interval_ms_remote_scan = 10_000
        trace = None
        trace_attempts = []
        flow_events = []
        if trace_mode is not None:
            rules = {"queue.readiness": "info"}
            if trace_mode == "callback":
                rules["queue.exclusion"] = "info"
            trace = BreadcrumbTraceCollector(
                lambda: True, max_entries=256, policy={"default": "off", "rules": rules},
            )
            self.context.breadcrumb_trace = trace
            self.addCleanup(trace.close)
            record = trace.record
            selected_correlation = f"fractional-mtime:{opaque_trace_correlation(selected_id)}"

            def record_preflight(source, message, details, **envelope):
                if envelope.get("corr_id") == selected_correlation:
                    if message == "queue_preflight_outcome":
                        trace_attempts.append(details)
                        if trace_mode == "raising":
                            raise RuntimeError("selected collision trace sink")
                    if trace_mode == "callback" and message in ("queue_dispatch", "queue_callback", "queue_http_wait"):
                        flow_events.append((message, details, envelope["flow_id"]))
                        if message == "queue_callback":
                            raise RuntimeError("selected callback trace sink")
                return record(source, message, details, **envelope)

            self.enterContext(patch.object(trace, "record", side_effect=record_preflight))
        self.controller = owner = Controller(self.context, self.controller_persist)
        stage = Path(owner._placement_paths.stage(pair), name, leaf_name)
        source = Path(self.remote_movies, name, stage.name)
        final = Path(self.local_movies, name, stage.name)
        for path in (stage, source, final):
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(retained)
            os.utime(path, ns=(stage_stamp, stage_stamp))
        if cross_device:
            self.assertNotEqual(stage.parent.stat().st_dev, final.parent.stat().st_dev)
        if outcome == "stale-final":
            for path in (stage, source, final):
                sibling = path.with_name("sibling.bin")
                sibling.write_bytes(retained)
                os.utime(sibling, ns=(stage_stamp, stage_stamp))
        original_inode = stage.stat().st_ino
        if terminalizable:
            self.controller_persist.stopped_file_names.add(root_id)
            for path in (stage, source):
                sibling = path.with_name("remaining.bin")
                sibling.write_bytes(b"complete Stage-only sibling")
                os.utime(sibling, ns=(stage_stamp, stage_stamp))
        else:
            self._write_file(source.parent, "remaining.bin", 16 * 1024)
        peer_source = Path(peer_remote, peer_name, "payload.bin")
        peer_source.parent.mkdir()
        self._write_file(peer_source.parent, peer_source.name, peer_size)
        if other_stop:
            other_dir = Path(peer_remote, name)
            other_dir.mkdir()
            self._write_file(other_dir, leaf_name, len(retained))
        for root in (self.remote_movies, peer_remote):
            self._allow_group_access(root)
        owner.start()
        builder = owner._Controller__model_builder
        self._process_until(lambda: all(owner.scans.reconciled(scope) for scope in (pair, peer_pair))
                            and builder.has_unresolved_staging_collision(root_id)
                            and (not terminalizable or root_id in builder.get_terminalizable_staging_collision_file_ids()),
                            "Native scanners did not establish the selected collision")
        self.assertEqual(terminalizable, root_id in builder.get_terminalizable_staging_collision_file_ids())
        app = self._authenticated_delete_app()
        held, release, stop_enqueued = Event(), Event(), Event()
        joining, release_join = Event(), Event()
        stale_outcomes = []
        seen_rejoins = []
        successors = []
        storage_calls = []
        refusals = []
        mounts = placement_publication.reject_nested_mounts_or_reparse_points
        select = QueueCollisionBatch.select
        prove_successor = QueueCollisionBatch.prove_successor
        claim = collision_claim.begin_comparison
        sidecar = collision_claim.write_sidecar
        ingress, native = owner.queue_command, owner._Controller__lftp.queue
        record_readiness = owner.queue_events.record

        def action(verb, filename, file_id):
            encoded = quote(quote(filename, safe=""), safe="")
            return app.post(f"/server/command/{verb}/{encoded}?{urlencode({'file_id': file_id})}", expect_errors=True)

        def observe_ingress(command):
            ingress(command)
            if command.action is Controller.Command.Action.STOP and command.filename == stop_id:
                stop_enqueued.set()

        def hold_mount(path, **kwargs):
            if cross_device and path == str(stage.parent):
                storage_calls.append(any(frame.function == "__process_commands_impl" for frame in inspect.stack(context=0)))
            if path == str(stage if child else stage.parent) and not held.is_set():
                held.set()
                self.assertTrue(release.wait(9), "selected mount walk expired")
            return mounts(path, **kwargs)

        def hold_rejoin(batch, readers, token, identity, active_claim, trace, *, fingerprint=None):
            if identity[0] == selected_id:
                seen_rejoins.append((tuple(leaf.relative for leaf in batch.leaves), token, active_claim is None))
            if outcome == "stale-final" and identity[0] == selected_id and not joining.is_set():
                self.assertIsNone(active_claim)
                self.assertEqual(["retained.bin", "sibling.bin"], [leaf.relative for leaf in batch.leaves])
                sibling = final.with_name("sibling.bin")
                original = sibling.stat()
                replacement = final.with_name("replacement.bin")
                replacement.write_bytes(b"x" * len(retained))
                os.utime(replacement, ns=(stage_stamp, stage_stamp))
                os.replace(replacement, sibling)
                self.assertNotEqual(original.st_ino, sibling.stat().st_ino)
                joining.set()
                try:
                    return select(batch, readers, token, identity, active_claim, trace, fingerprint=fingerprint)
                except CollisionRefusal as refusal:
                    stale_outcomes.append(str(refusal))
                    raise
            if stop_at_rejoin and identity[0] == selected_id and not joining.is_set():
                self.assertIsNone(active_claim)
                self.assertTrue(list(stage.parent.glob(".seedsync-retire-*.json")))
                joining.set()
                self.assertTrue(release_join.wait(3), "selected rename authority rejoin expired")
            return select(batch, readers, token, identity, active_claim, trace, fingerprint=fingerprint)

        def observe_successor(batch, readers, token=None, fingerprint=None):
            prove_successor(batch, readers, token, fingerprint)
            if readers.staging == str(stage if child else stage.parent):
                successors.append((token, fingerprint, stage.exists()))

        def observe_readiness(file_id, event, details):
            if file_id == selected_id and event == "queue_preflight_outcome":
                fields = details() if callable(details) else details
                if fields.get("outcome") in ("reject", "rejected"):
                    refusals.append((fields.get("reason"), fields.get("collision_gate"),
                                     owner.scan_authority.tokens["remote"].get(pair)))
            return record_readiness(file_id, event, details)

        ingress_queue = owner._Controller__command_queue
        native_enqueue = ingress_queue.put
        queued_during_walk = []

        def observe_enqueue(command, *args, **kwargs):
            if held.is_set() and not release.is_set():
                queued_during_walk.append(command)
            return native_enqueue(command, *args, **kwargs)

        with patch.object(placement_publication, "reject_nested_mounts_or_reparse_points", hold_mount), \
                patch.object(QueueCollisionBatch, "select", hold_rejoin), \
                patch.object(QueueCollisionBatch, "prove_successor", observe_successor), \
                patch.object(collision_claim, "begin_comparison", wraps=claim) as claimed, \
                patch.object(collision_claim, "write_sidecar", wraps=sidecar) as sidecars, \
                patch.object(owner, "queue_command", side_effect=observe_ingress), \
                patch.object(ingress_queue, "put", side_effect=observe_enqueue), \
                patch.object(owner.queue_events, "record", side_effect=observe_readiness), \
                patch.object(owner._Controller__lftp, "queue", wraps=native) as sent, \
                ThreadPoolExecutor(max_workers=2) as requests, ThreadPoolExecutor(max_workers=1) as processing:
            target = requests.submit(action, "queue", leaf_name if child else name, selected_id)
            turn = processing.submit(self._process_until, held.is_set, "Selected Queue missed its mount walk")
            attached = None
            try:
                self.assertTrue(held.wait(5))
                turn.result(timeout=0.75)
                preparation = owner._collisions.preparation
                self.assertEqual(tuple(str(path if child else path.parent) for path in (stage, final)),
                                 preparation.queue_mount_roots)
                self.assertFalse(target.done())
                self.assertTrue(stage.is_file() and not list(stage.parent.glob(".seedsync-retire-*")))
                peer = requests.submit(action, "queue", peer_name, peer_id)
                self._process_until(peer.done, "Peer Queue waited for the selected mount walk")
                self.assertEqual(200, peer.result().status_int)
                samples = set()

                def peer_progress():
                    records = owner.get_model_root_updates(model_scope_id(peer_pair), [peer_id])["records"]
                    if records and 0 < (records[0]["transferred_size"] or 0) < peer_size:
                        samples.add(records[0]["transferred_size"])
                    return len(samples) >= 2

                self._process_until(peer_progress, "Peer native progress did not advance under the held walk")
                self.assertFalse(release.is_set())
                if duplicate:
                    attached = requests.submit(action, "queue", name, selected_id)
                    self._process_until(lambda: len(preparation.intent.command.callbacks) == 2,
                                        "Second authenticated Queue did not join the retained caller")
                    self.assertFalse(attached.done())
                stop = None
                renewed_token, fingerprint = preparation.scan_token, None
                if success or stop_at_rejoin or outcome == "stale-final":
                    authority = owner._Controller__progressive_remote_scan_state
                    accepted = authority.accepted_root_source(pair, name)
                    self.assertIsNotNone(accepted)
                    owner._Controller__remote_scan_process.force_scan(pair, caller="collision_mount_test")
                    self._process_until(
                        lambda: owner.scan_authority.tokens["remote"].get(pair) != preparation.scan_token
                        and owner.scans.reconciled(pair),
                        "Unchanged successor did not reach the Controller while the mount walk was held",
                    )
                    renewed = authority.accepted_root_source(pair, name)
                    self.assertEqual(accepted[1], renewed[1])
                    self.assertIs(renewed[0], builder.get_remote_source_root(root_id))
                    fingerprint = renewed[1]
                    renewed_token = owner.scan_authority.tokens["remote"][pair]
                if stop_at_rejoin:
                    release.set()
                    rejoin_turn = processing.submit(self._process_until, joining.is_set, "Selected Queue missed its rejoin")
                    self.assertTrue(joining.wait(3))
                    stop = requests.submit(action, "stop", name, stop_id)
                    self.assertTrue(stop_enqueued.wait(1))
                    release_join.set()
                    rejoin_turn.result(timeout=2)
                elif outcome == "stale-source":
                    self._write_file(source.parent, "remaining.bin", 32 * 1024)
                    owner._Controller__remote_scan_process.force_scan(pair, caller="collision_mount_test")
                    self._process_until(
                        lambda: owner.scan_authority.tokens["remote"].get(pair) != preparation.scan_token
                        and owner._Controller__model.published_file(selected_id).remote_size == len(retained) + 32 * 1024,
                        "Genuine changed Remote source did not reach the Controller",
                    )
                elif outcome == "root-link":
                    other = Path(self.work_dir, "detached-collision")
                    stage.parent.rename(other)
                    stage.parent.symlink_to(other, target_is_directory=True)
            finally:
                release.set()
                release_join.set()
            self._process_until(lambda: target.done() and (stop is None or stop.done()),
                                "Selected Queue did not settle after the mount walk")
            if stop is not None:
                self.assertEqual(409 if child or other_stop else 200, stop.result().status_int, stop.result().text)
                if other_stop:
                    self.assertIn(f"File '{stop_id}' is not Queued or Downloading", stop.result().text)
                elif child:
                    self.assertIn("Collision custody is still pending", stop.result().text)
            self.assertFalse(any(command is preparation.intent.command for command in queued_during_walk),
                             "Queue restarted preflight while its preparation was still running")
            self.assertEqual(200 if success else 409, target.result().status_int,
                             (target.result().text, refusals))
            if attached is not None:
                self.assertEqual(200, attached.result(timeout=3).status_int)
            if success:
                self.assertTrue(successors)
                self.assertTrue(all(token[0] == renewed_token[0] and token[1] > renewed_token[1] and
                                    value == fingerprint and not staged
                                    for token, value, staged in successors))
            if outcome == "stale-final":
                self.assertEqual(["collision_authority_stale"], stale_outcomes, seen_rejoins)
            self.assertEqual([peer_name, selected] if success else [peer_name],
                             [call.args[0] for call in sent.call_args_list])
            self.assertEqual(1 if success else 0, claimed.call_count)
            if cross_device:
                self.assertEqual([False], storage_calls)
            if outcome == "root-link":
                sidecars.assert_not_called()
                self.assertTrue(stage.parent.is_symlink())
        peer_final = Path(peer_local, peer_name, peer_source.name)
        self._process_until(peer_final.is_file, "Independent payload did not reach Final")
        self.assertEqual(peer_source.read_bytes(), peer_final.read_bytes())
        self.assertEqual(retained, final.read_bytes())
        if success and not child:
            self._process_until(lambda: final.with_name("remaining.bin").is_file(), "Selected Queue did not reach Final")
            self.assertEqual(source.with_name("remaining.bin").read_bytes(),
                             final.with_name("remaining.bin").read_bytes())
        elif not success:
            self.assertEqual(original_inode, stage.stat().st_ino)
            self.assertEqual(retained, stage.read_bytes())
            if outcome == "stale-final":
                self.assertEqual(retained, stage.with_name("sibling.bin").read_bytes())
        self.assertFalse(list(stage.parent.glob(".seedsync-retire-*")))
        if trace is not None:
            self.assertTrue(any(event["reason"] == "collision_equal_scoped_rescan" for event in trace_attempts))
            events = trace.query_events(category="queue.readiness", stage="queue_readiness", limit=256)["events"]
            selected_events = [event for event in events if event["message"] == "queue_preflight_outcome" and
                               event["corr_id"] == selected_correlation]
            self.assertEqual(trace_mode != "raising", bool(selected_events))
            if trace_mode == "callback":
                submitted = [flow for message, details, flow in flow_events
                             if message == "queue_dispatch" and details["result"] == "submitted"]
                self.assertEqual(1, len(submitted))
                self.assertRegex(submitted[0], r"^fractional-queue:[0-9a-f]{16}$")
                callbacks = [(details["callback_index"], details["callback_count"], flow)
                             for message, details, flow in flow_events if message == "queue_callback"]
                self.assertEqual([(0, 2, submitted[0]), (1, 2, submitted[0])], callbacks)
                waits = [(details["outcome"], flow) for message, details, flow in flow_events if message == "queue_http_wait"]
                self.assertEqual([("success", submitted[0])] * 2, waits)

    def test_admitted_stop_commits_restart_revocation_before_native_kill_without_holding_peer(self):
        self._exercise_ordered_folder_stop("accepted")

    def test_rejected_stop_restores_exact_restart_intent_without_holding_peer(self):
        self._exercise_ordered_folder_stop("rejected")

    def test_refused_stop_submission_restores_restart_intent_without_holding_peer(self):
        self._exercise_ordered_folder_stop("executor_rejected")

    def test_failed_folder_stop_save_does_not_dispatch_native_kill(self):
        self._exercise_ordered_folder_stop("write_error")

    def _exercise_ordered_folder_stop(self, outcome):
        name, leaf, peer_size = "stop-folder", "transfer.bin", 3 * 1024 * 1024
        pair, peer = self.movies_pair_id, self.tv_pair_id
        selected_id, peer_id = (ModelFile.build_file_id(name, scope) for scope in (pair, peer))
        for remote, size in ((self.remote_movies, 6 * 1024 * 1024), (self.remote_tv, peer_size)):
            root = Path(remote, name)
            root.mkdir()
            self._write_file(root, leaf, size)
            self._allow_group_access(remote)
        self.context.config.lftp.rate_limit = 512 * 1024
        self.context.config.lftp.num_max_connections_per_dir_file = 1
        self.context.config.lftp.num_max_parallel_downloads = 2
        path = Path(self.work_dir, "controller-state.json")
        persist = self.controller_persist
        self.controller = Controller(self.context, persist, controller_persist_path=str(path))
        controller = self.controller
        controller.start()
        selected_stage = Path(controller._placement_paths.stage(pair), name, leaf)
        peer_stage = Path(controller._placement_paths.stage(peer), name, leaf)
        self._process_until(lambda: all(controller.scans.reconciled(scope) for scope in (pair, peer)),
                            "Both native source pairs must reconcile")
        app = self._authenticated_delete_app()

        def action(verb, scope):
            query = urlencode({"file_id": ModelFile.build_file_id(name, scope), "path_pair_id": scope})
            return app.post(f"/server/command/{verb}/{name}?{query}", expect_errors=True)

        prepared, release, inverse, release_inverse, shutdown = (Event() for _ in range(5))
        prepare = persist._prepare_file
        backend_stop = controller._Controller__lftp.kill
        kills, refused_submissions = [], []
        identity = None

        @contextmanager
        def hold(pathname, serialize):
            with prepare(pathname, serialize) as tmp:
                saved = ControllerPersist.from_file(tmp)
                marker = selected_id in saved.stopped_file_names
                intent = saved.folder_resume_intents.get(selected_id)
                if Path(pathname) == path:
                    if marker and intent is None and not prepared.is_set():
                        prepared.set()
                        self.assertTrue(release.wait(10))
                        if outcome == "write_error":
                            raise OSError("injected folder Stop preparation failure")
                    elif (kills or refused_submissions) and outcome in ("rejected", "executor_rejected") and \
                            intent == identity and not marker and not inverse.is_set():
                        inverse.set()
                        self.assertTrue(release_inverse.wait(10))
                yield tmp

        def stop_backend(target, **kwargs):
            if target == name and kwargs.get("path_pair_id") == pair:
                saved = ControllerPersist.from_file(path)
                kills.append((selected_id in saved.stopped_file_names, selected_id in saved.folder_resume_intents))
                if outcome == "rejected":
                    return False
            return backend_stop(target, **kwargs)

        owner = controller._Controller__lftp_owner
        submit_backend = owner.submit

        def submit_command(command, *args, **kwargs):
            if outcome == "executor_rejected" and command.action == "stop" and command.file_id == selected_id:
                saved = ControllerPersist.from_file(path)
                refused_submissions.append((selected_id in saved.stopped_file_names, selected_id in saved.folder_resume_intents))
                return False
            return submit_backend(command, *args, **kwargs)

        def run():
            while not shutdown.is_set():
                controller.process()
                shutdown.wait(0.01)

        def progress(scope, file_id, stage, *, after=0):
            limit = time.monotonic() + 4
            while time.monotonic() < limit:
                records = controller.get_model_root_updates(scope, [file_id])["records"]
                if records and records[0]["state"] == "downloading" and \
                        (records[0]["transferred_size"] or 0) > after and stage.is_file() and stage.stat().st_size > after:
                    return records[0]["transferred_size"]
                shutdown.wait(0.02)
            self.fail("Scoped progress and Stage bytes must grow before the selected write is released")

        with patch.object(persist, "_prepare_file", hold), patch.object(controller._Controller__lftp, "kill", stop_backend), \
                patch.object(owner, "submit", submit_command), \
                ThreadPoolExecutor(max_workers=3) as pool:
            driver = pool.submit(run)
            try:
                self.assertEqual(200, pool.submit(action, "queue", pair).result(timeout=5).status_int)
                progress(pair, selected_id, selected_stage)
                original = ControllerPersist.from_file(path)
                identity = original.folder_resume_intents[selected_id]
                self.assertNotIn(selected_id, original.stopped_file_names)
                stopped = pool.submit(action, "stop", pair)
                self.assertTrue(prepared.wait(4))
                self.assertFalse(stopped.done())
                self.assertFalse(kills)
                self.assertEqual(200, pool.submit(action, "queue", peer).result(timeout=3).status_int)
                peer_progress = progress(peer, peer_id, peer_stage)
                during = ControllerPersist.from_file(path)
                self.assertEqual(identity, during.folder_resume_intents[selected_id])
                self.assertIn(peer_id, during.folder_resume_intents)
                self.assertNotIn(selected_id, during.stopped_file_names)
                self.assertFalse(stopped.done())
                self.assertFalse(kills)
                release.set()
                if outcome in ("rejected", "executor_rejected"):
                    self.assertTrue(inverse.wait(4))
                    self.assertEqual([(True, False)], kills + refused_submissions)
                    self.assertFalse(stopped.done())
                    before_inverse = ControllerPersist.from_file(path)
                    self.assertIn(selected_id, before_inverse.stopped_file_names)
                    self.assertNotIn(selected_id, before_inverse.folder_resume_intents)
                    progress(peer, peer_id, peer_stage, after=peer_progress)
                    release_inverse.set()
                response = stopped.result(timeout=5)
            finally:
                release.set()
                release_inverse.set()
                shutdown.set()
                driver.result(timeout=5)

        saved = ControllerPersist.from_file(path)
        self.assertNotIn(peer_id, saved.stopped_file_names)
        if outcome == "accepted":
            self.assertEqual(200, response.status_int)
            self.assertEqual([(True, False)], kills)
            self.assertIn(selected_id, saved.stopped_file_names)
            self.assertNotIn(selected_id, saved.folder_resume_intents)
        else:
            status, error = {
                "rejected": (409, "File could not be stopped"),
                "executor_rejected": (503, "Transfer backend is shutting down"),
                "write_error": (503, "Folder restart intent could not be revoked"),
            }[outcome]
            self.assertEqual(status, response.status_int)
            self.assertIn(error, response.text)
            self.assertEqual([(True, False)] if outcome == "rejected" else [], kills)
            self.assertEqual([(True, False)] if outcome == "executor_rejected" else [], refused_submissions)
            self.assertEqual(identity, saved.folder_resume_intents[selected_id])
            self.assertNotIn(selected_id, saved.stopped_file_names)

        peer_final = Path(self.local_tv, name, leaf)
        self._process_until(peer_final.is_file, "The unrelated folder never reached Final")
        self.assertEqual(bytes([255]) * peer_size, peer_final.read_bytes())
        if outcome == "accepted":
            controller.exit()
            before = selected_stage.stat()
            self.controller = Controller(self.context, ControllerPersist.from_file(path), controller_persist_path=str(path))
            self.controller.start()
            selected_backend = self.controller._Controller__lftp
            with patch.object(selected_backend, "queue", wraps=selected_backend.queue) as native_queue:
                self._process_until(lambda: self.controller._startup_recovery.complete,
                                    "Cold startup did not settle current scans")
                native_queue.assert_not_called()
            self.assertTrue(os.path.samestat(before, selected_stage.stat()))
            self.assertEqual(before.st_size, selected_stage.stat().st_size)

    def test_guarded_folder_restart_write_preserves_native_custody_and_peer_progress(self):
        name, complete, leaf, size = "guarded-folder", "complete.bin", "transfer.bin", 2 * 1024 * 1024
        pair, peer = self.movies_pair_id, self.tv_pair_id
        selected_id, peer_id = (ModelFile.build_file_id(name, scope) for scope in (pair, peer))
        for remote in (self.remote_movies, self.remote_tv):
            root = Path(remote, name)
            root.mkdir()
            self._write_file(root, leaf, size)
            self._allow_group_access(remote)
        witness = b"complete synthetic Stage witness" * 1024
        source = Path(self.remote_movies, name, complete)
        source.write_bytes(witness)
        timestamp = 1_700_000_000_000_000_000
        os.utime(source, ns=(timestamp, timestamp))
        self._allow_group_access(self.remote_movies)
        self.context.config.lftp.rate_limit = 512 * 1024
        self.context.config.lftp.num_max_connections_per_dir_file = 1
        self.context.config.lftp.num_max_parallel_downloads = 2
        # The initial Local scan must see the held Stage witness. Give its
        # admission proof time to reach the authenticated command drain.
        self.context.config.controller.interval_ms_local_scan = 10_000
        destination = Path(self.work_dir, "controller-state.json")
        persist = self.controller_persist
        self.controller = Controller(self.context, persist, controller_persist_path=str(destination))
        controller = self.controller
        selected_stage = Path(controller._placement_paths.stage(pair), name, complete)
        peer_stage = Path(controller._placement_paths.stage(peer), name, leaf)
        selected_stage.parent.mkdir(parents=True)
        selected_stage.write_bytes(witness)
        os.utime(selected_stage, ns=(timestamp, timestamp))
        inode = selected_stage.stat().st_ino
        child_id = ModelFile.build_file_id(f"{name}/{complete}", pair)
        reservation = controller._reserve_move_attempt(child_id)
        self.assertIsNotNone(reservation)
        controller.start()

        def custody():
            if not all(controller.scans.reconciled(scope) for scope in (pair, peer)):
                return False
            try:
                file = controller._Controller__model.get_file(selected_id)
            except ModelError:
                return False
            plan = controller._Controller__queue_staging_plan(file)
            return isinstance(plan, QueueStagingPlan) and [entry.relative_path for entry in plan.leaves] == [complete]

        self._process_until(custody, "Native scan did not activate exact guarded Stage custody")
        app = self._authenticated_delete_app()
        prepared, release, shutdown, native_accepted = (Event() for _ in range(4))
        prepare = persist._prepare_file
        backend_queue = controller._Controller__lftp.queue
        submit = controller._Controller__submit_lftp_operation
        staging_current = controller._Controller__queue_staging_dispatch_current
        submitted = []

        def action(scope):
            query = urlencode({"file_id": ModelFile.build_file_id(name, scope), "path_pair_id": scope})
            return app.post(f"/server/command/queue/{name}?{query}", expect_errors=True)

        @contextmanager
        def hold(path, serialize):
            with prepare(path, serialize) as tmp:
                if Path(path) == destination and not prepared.is_set():
                    intent = ControllerPersist.from_file(tmp).folder_resume_intents.get(selected_id)
                    if intent is not None:
                        self.assertTrue(native_accepted.is_set())
                        self.assertEqual(submitted[0][2], intent)
                        prepared.set()
                        self.assertTrue(release.wait(10))
                yield tmp

        def observe_submit(verb, run, file_id=None, *args, **kwargs):
            if verb == "queue" and file_id == selected_id:
                dispatch = kwargs["pending_dispatch"]
                guard, source = dispatch.queue_guard, dispatch.folder_restart_source
                self.assertIsInstance(guard, StagingQueueGuard)
                self.assertIsNotNone(source)
                self.assertIs(guard.plan.source, source.source)
                self.assertEqual(selected_id, source.file_id)
                roots = source.root_identities()
                self.assertIsNotNone(roots)
                self.assertEqual(dispatch.folder_resume_intent, source.identity(roots))
                submitted.append((dispatch, guard, dispatch.folder_resume_intent))
                if destination.exists():
                    self.assertNotIn(selected_id, ControllerPersist.from_file(destination).folder_resume_intents)
            return submit(verb, run, file_id, *args, **kwargs)

        def observe_staging_current(file_id, dispatch, guard, stage_path, relative_path):
            if file_id == selected_id:
                expected_dispatch, expected_guard, _ = submitted[0]
                self.assertIs(expected_dispatch, dispatch)
                self.assertIs(expected_guard, guard)
            return staging_current(file_id, dispatch, guard, stage_path, relative_path)

        def queue_backend(*args, **kwargs):
            result = backend_queue(*args, **kwargs)
            if kwargs.get("remote_base_dir_path") == self.remote_movies and result is not False:
                controller._release_move_attempt(child_id, reservation)
                native_accepted.set()
            return result

        def run():
            while not shutdown.is_set():
                controller.process()
                shutdown.wait(0.01)

        with patch.object(persist, "_prepare_file", hold), \
                patch.object(controller, "_Controller__submit_lftp_operation", observe_submit), \
                patch.object(controller, "_Controller__queue_staging_dispatch_current", observe_staging_current), \
                patch.object(controller._Controller__lftp, "queue", queue_backend), ThreadPoolExecutor(max_workers=3) as pool:
            request = pool.submit(action, pair)
            driver = pool.submit(run)
            try:
                self.assertTrue(prepared.wait(4))
                self.assertFalse(request.done())
                peer_request = pool.submit(action, peer)
                self.assertEqual(200, peer_request.result(timeout=3).status_int)
                deadline = time.monotonic() + 4
                while time.monotonic() < deadline:
                    frame = controller.get_model_root_updates(peer, [peer_id])["records"]
                    if (frame and (frame[0]["transferred_size"] or 0) > 0
                            and peer_stage.is_file() and peer_stage.stat().st_size > 0):
                        self.assertEqual("downloading", frame[0]["state"])
                        self.assertFalse(frame[0]["explicitly_stopped"])
                        break
                    shutdown.wait(0.02)
                else:
                    self.fail("Disjoint scope did not publish physical progress while held")
                self.assertFalse(request.done())
                self.assertEqual({peer_id}, set(ControllerPersist.from_file(destination).folder_resume_intents))
            finally:
                release.set()
                try:
                    response = request.result(timeout=5)
                finally:
                    shutdown.set()
                    driver.result(timeout=5)
            self.assertEqual(200, response.status_int)
        selected_final = Path(self.local_movies, name, complete)
        peer_final = Path(self.local_tv, name, leaf)
        self._process_until(lambda: selected_final.is_file() and peer_final.is_file(), "The folders did not reach Final")
        self.assertEqual(inode, selected_final.stat().st_ino)
        self.assertEqual(witness, selected_final.read_bytes())
        self.assertEqual(bytes([255]) * size, peer_final.read_bytes())

    def test_authenticated_queue_alias_cannot_acknowledge_held_guarded_folder(self):
        from model import ModelError

        name, peer_name, complete, leaf = "guarded-alias", "guarded-peer", "complete.bin", "transfer.bin"
        pair, peer = self.movies_pair_id, self.tv_pair_id
        file_id = ModelFile.build_file_id(name, pair)
        child_id = ModelFile.build_file_id(f"{name}/{complete}", pair)
        for remote, folder in ((self.remote_movies, name), (self.remote_tv, peer_name)):
            (root := Path(remote, folder)).mkdir()
            self._write_file(root, leaf, 12 * 1024 * 1024)
        content, stamp = b"guarded staging content" * 1024, 1_700_000_000_000_000_000
        source = Path(self.remote_movies, name, complete)
        source.write_bytes(content)
        os.utime(source, ns=(stamp, stamp))
        self._allow_group_access(self.remote_movies)
        self._allow_group_access(self.remote_tv)
        self.context.config.controller.interval_ms_local_scan = 10_000
        self.context.config.lftp.rate_limit = 512 * 1024
        self.context.config.lftp.num_max_connections_per_dir_file = 1
        self.context.config.lftp.num_max_parallel_downloads = 2
        self.controller = Controller(self.context, self.controller_persist)
        controller = self.controller
        stage = Path(controller._placement_paths.stage(pair), name, complete)
        stage.parent.mkdir(parents=True)
        stage.write_bytes(content)
        os.utime(stage, ns=(stamp, stamp))
        peer_stage = Path(controller._placement_paths.stage(peer), peer_name, leaf)
        self.assertIsNotNone(controller._reserve_move_attempt(child_id))
        controller.start()

        def guarded_stage_ready():
            try:
                root = controller._Controller__model.get_file(file_id)
            except ModelError:
                return False
            plan = controller._Controller__queue_staging_plan(root)
            return isinstance(plan, QueueStagingPlan) and [entry.relative_path for entry in plan.leaves] == [complete]

        self._process_until(lambda: all(controller.scans.reconciled(scope) for scope in (pair, peer))
                            and guarded_stage_ready(), "Folder did not establish exact Stage custody")
        self.context.args.html_path = self.temp_dir
        store = ApiKeyStore(file_path=os.path.join(self.work_dir, "guarded-alias-keys.json"))
        key = store.create_api_key("guarded-alias-test", ["admin"])
        wsgi = WebAppBuilder(self.context, controller, AutoQueuePersist(), store).build()
        auth = {"HTTP_AUTHORIZATION": "Bearer " + key["secret"]}
        check = controller._Controller__queue_staging_dispatch_current
        queue = controller._Controller__lftp.queue
        started, release = Event(), Event()
        attempts, selected_sends = [], []

        def hold(check_id, pending, *args, **kwargs):
            if check_id == file_id:
                attempts.append(pending)
                started.set()
                self.assertTrue(release.wait(10))
            return check(check_id, pending, *args, **kwargs)

        def observe_send(target, *args, **kwargs):
            if target == name:
                selected_sends.append(target)
            return queue(target, *args, **kwargs)

        def post(folder, scope=None):
            path = f"/server/command/queue/{folder}"
            if scope is not None:
                path += "?" + urlencode({"file_id": ModelFile.build_file_id(folder, scope), "path_pair_id": scope})
            return WebTestApp(wsgi, extra_environ=auth).post(path, expect_errors=True)

        with patch.object(controller, "_Controller__queue_staging_dispatch_current", hold), \
                patch.object(controller._Controller__lftp, "queue", observe_send), ThreadPoolExecutor(max_workers=2) as http:
            peer_request = http.submit(post, peer_name, peer)
            self._process_until(lambda: peer_request.done() and peer_stage.is_file(), "Peer Queue did not reach Stage")
            self.assertEqual(200, peer_request.result().status_int)
            self._process_until(guarded_stage_ready, "Peer Queue did not leave current selected Stage custody")
            original = http.submit(post, name, pair)
            try:
                self._process_until(started.is_set, "Selected native Stage authority did not reach the held check")
                self.assertFalse(original.done())
                guard = getattr(attempts[0], "queue_guard", None) or getattr(attempts[0], "guarded_staging", None)
                self.assertIsNotNone(guard)
                prior = peer_stage.stat().st_size
                self.assertLess(prior, 12 * 1024 * 1024)
                canonical = http.submit(post, name, pair)
                self._process_until(canonical.done, "Canonical duplicate did not settle during the held check")
                self.assertEqual(409, canonical.result().status_int)
                self.assertIn("already awaiting transfer admission", canonical.result().text)
                alias = http.submit(post, name)
                self._process_until(alias.done, "Legacy alias did not settle during the held check")
                alias_response = alias.result()
                self.assertFalse(original.done())
                self._process_until(lambda: peer_stage.is_file() and peer_stage.stat().st_size > prior,
                                    "Held Queue blocked peer Stage progress")
            finally:
                self.controller_persist.stopped_file_names.add(child_id)
                release.set()
                self._process_until(original.done, "Original Queue did not settle after the Stop marker was observed")
            self.assertEqual(409, original.result().status_int)
        self.assertEqual(1, len(attempts))
        self.assertEqual([], selected_sends)
        self.assertEqual(409, alias_response.status_int, alias_response.text)
        self.assertIn("already awaiting transfer admission", alias_response.text)

    def test_guarded_queue_waits_for_current_periodic_local_scan(self):
        self._exercise_guarded_queue_during_local_scan("queue")

    def test_authenticated_initial_queue_joins_held_scan_without_blocking_a_peer(self):
        self._exercise_authenticated_initial_queue_during_scan(stop=False)

    def test_authenticated_stop_retires_both_initial_queue_waiters_while_peer_progresses(self):
        self._exercise_authenticated_initial_queue_during_scan(stop=True)

    def _exercise_authenticated_initial_queue_during_scan(self, *, stop):
        name, leaf = "initial-wait-folder", "transfer.bin"
        pair, peer = self.movies_pair_id, self.tv_pair_id
        selected_id, peer_id = (ModelFile.build_file_id(name, scope) for scope in (pair, peer))
        selected_size, peer_size = 3 * 1024 * 1024, 2 * 1024 * 1024
        for root, size in ((self.remote_movies, selected_size), (self.remote_tv, peer_size)):
            folder = Path(root, name)
            folder.mkdir()
            self._write_file(folder, leaf, size)
            self._allow_group_access(root)
        # A present Final namespace rules out the exact missing-root shortcut.
        Path(self.local_movies, name).mkdir()
        self.context.config.controller.interval_ms_local_scan = 10_000
        self.context.config.lftp.rate_limit = 512 * 1024
        self.context.config.lftp.num_max_connections_per_dir_file = 1
        self.context.config.lftp.num_max_parallel_downloads = 2
        self._start_controller()
        controller = self.controller
        self._process_until(lambda: all(controller.scans.reconciled(scope) for scope in (pair, peer)),
                            "Both Queue scopes must start reconciled")
        scanner = controller._Controller__local_scan_process
        native_scanner = scanner._ScannerProcess__scanner
        scan = native_scanner.scan
        held, release = Event(), Event()
        app = self._authenticated_delete_app()
        native_queue = Lftp.queue
        sends = []

        def hold_selected_scan():
            if not held.is_set() and scanner._ScannerProcess__inline_scan_target_path_pair_ids == {pair}:
                held.set()
                self.assertTrue(release.wait(10))
            return scan()

        def observe_send(backend, target, is_dir, **kwargs):
            if target == name:
                sends.append(kwargs["remote_base_dir_path"])
            return native_queue(backend, target, is_dir, **kwargs)

        def action(scope, file_id, verb="queue"):
            query = urlencode({"file_id": file_id, "path_pair_id": scope})
            return app.post(f"/server/command/{verb}/{name}?{query}", expect_errors=True)

        def peer_is_growing():
            records = controller.get_model_root_updates(peer, [peer_id])["records"]
            return records and 0 < (records[0]["transferred_size"] or 0) < peer_size

        with patch.object(native_scanner, "scan", hold_selected_scan), patch.object(Lftp, "queue", observe_send), \
                ThreadPoolExecutor(max_workers=3) as requests:
            try:
                scanner.prioritize_scan(pair, require_successor=True)
                self.assertTrue(held.wait(3), "The selected native Local scan did not enter")
                token = scanner.current_targeted_scan_token(pair)
                self.assertIsNotNone(token)
                # Model the selected pair losing its earlier aggregate publication. The actual
                # in-flight targeted generation must provide the replacement evidence.
                with controller._Controller__model_lock:
                    controller.scan_authority.local.discard(pair)
                selected = requests.submit(action, pair, selected_id)
                intents = controller._Controller__deferred_queue_intents
                self._process_until(lambda: selected.done() or selected_id in intents, "Queue did not park for scan")
                self.assertFalse(selected.done())
                carrier = intents[selected_id]
                self.assertEqual("initial_rescan", carrier.phase)
                self.assertIsNone(carrier.staging_scan_wait)
                self.assertEqual(token, carrier.joined_rescan_tokens["local"])
                duplicate = requests.submit(action, pair, selected_id)
                unselected = requests.submit(action, peer, peer_id)
                self._process_until(lambda: unselected.done() and len(carrier.command.callbacks) == 2,
                                    "Peer admission or duplicate coalescing waited for the selected scan")
                self.assertIs(carrier, intents[selected_id])
                self.assertEqual(200, unselected.result().status_int)
                self._process_until(peer_is_growing, "Peer did not publish progress while Local scan was held")
                self.assertEqual([self.remote_tv], sends)
                self.assertFalse(selected.done() or duplicate.done())
                if stop:
                    stopped = requests.submit(action, pair, selected_id, "stop")
                    self._process_until(lambda: stopped.done() and selected.done() and duplicate.done(),
                                        "Stop did not retire both waiting Queues during the selected scan")
                    self.assertEqual(200, stopped.result().status_int)
                    self.assertEqual([409, 409], [selected.result().status_int, duplicate.result().status_int])
                    self.assertNotIn(selected_id, intents)
            finally:
                release.set()

            selected_final, peer_final = (Path(local, name, leaf) for local in (self.local_movies, self.local_tv))
            if stop:
                self._process_until(peer_final.is_file, "The peer Queue did not reach Final after Stop")
                self.assertEqual([self.remote_tv], sends)
                self.assertFalse(selected_final.exists())
                self.assertIn(selected_id, self.controller_persist.stopped_file_names)
            else:
                self._process_until(lambda: selected.done() and duplicate.done(), "Selected Queue did not join the scan")
                self.assertEqual([200, 200], [selected.result().status_int, duplicate.result().status_int])
                replay = requests.submit(action, pair, selected_id)
                self._process_until(replay.done, "Idempotent Queue did not settle")
                self.assertEqual(200, replay.result().status_int)
                self._process_until(lambda: selected_final.is_file() and peer_final.is_file(), "The Queues did not reach Final")
                self.assertEqual([self.remote_tv, self.remote_movies], sends)
                self.assertEqual(bytes([255]) * selected_size, selected_final.read_bytes())
            self.assertEqual(bytes([255]) * peer_size, peer_final.read_bytes())

    def test_overdue_work_lock_reports_owner_and_refuses_authenticated_queue(self):
        name, pair = "isolation-lock.bin", self.movies_pair_id
        self._write_file(self.remote_movies, name, 1024)
        self._allow_group_access(self.remote_movies)
        self._start_controller()
        controller = self.controller
        self._process_until(lambda: controller.scans.reconciled(pair), "Queue scope did not reconcile")
        app = self._authenticated_delete_app()
        lock = controller._Controller__work_state_lock
        entered, release, overdue = Event(), Event(), Event()
        timestamps, contention, errors = {}, [], []

        class OwnerLog(logging.Handler):
            def emit(self, record):
                message = record.getMessage()
                if "hold_work_lock:" not in message or "lock=work_state" not in message:
                    return
                if "Controller lock contention" in message:
                    contention.append(message)
                elif record.levelno >= logging.ERROR and "exceeded hold limit" in message:
                    errors.append(message)
                    timestamps["overdue"] = time.monotonic()
                    overdue.set()

        def hold_work_lock():
            with lock:
                timestamps["held"] = time.monotonic()
                entered.set()
                release.wait(5)

        log = OwnerLog()
        self.logger.addHandler(log)
        owner = Thread(target=hold_work_lock)
        owner.start()
        try:
            self.assertTrue(entered.wait(2))
            self.assertFalse(lock.acquire(blocking=False))
            self.assertTrue(overdue.wait(3), "Expected an overdue error before lock release")
            self.assertGreaterEqual(timestamps["overdue"] - timestamps["held"], 1.0)
            self.assertTrue(owner.is_alive() and not release.is_set())
            self.assertEqual(1, len(errors))
            self.assertTrue(any("wait_site=TestControllerMultiPath.test_overdue_work_lock_reports_owner" in message
                                for message in contention))
            query = urlencode({"file_id": ModelFile.build_file_id(name, pair), "path_pair_id": pair})
            started = time.monotonic()
            response = app.post(f"/server/command/queue/{name}?{query}", expect_errors=True)
            refusal_seconds = time.monotonic() - started
            self.assertEqual(503, response.status_int, response.text)
            self.assertIn("Controller is busy", response.text)
            self.assertLess(refusal_seconds, 1.0)
            self.assertTrue(owner.is_alive() and controller._Controller__command_queue.empty())
            print(f"R10 contended lock {contention!r}, overdue {errors!r}, refusal seconds {refusal_seconds:.4f}",
                  flush=True)
        finally:
            release.set()
            owner.join(2)
            self.logger.removeHandler(log)

    def test_isolation_while_selected_local_scan_reads(self):
        self._exercise_isolation_hold("local")

    def test_isolation_while_selected_remote_scan_request_is_live(self):
        self._exercise_isolation_hold("remote")

    @unittest.skipUnless(sys.platform == "linux" and os.path.ismount("/dev/shm"),
                         "requires separate Stage and Final filesystems")
    def test_isolation_while_selected_payload_copy_is_held(self):
        self._exercise_isolation_hold("copy")

    def _exercise_isolation_hold(self, phase):
        pair, cross = self.movies_pair_id, self.tv_pair_id
        same_name, cross_name = "isolation-same.bin", "isolation-cross.bin"
        peers = ((pair, same_name), (cross, cross_name))
        peer_size = 3 * 1024 * 1024
        self._write_file(self.remote_movies, same_name, peer_size)
        self._write_file(self.remote_tv, cross_name, peer_size)
        selected = "isolation-copy.bin" if phase == "copy" else "isolation-wait"
        selected_id = ModelFile.build_file_id(selected, pair)
        selected_size = 256 * 1024
        self.context.config.lftp.rate_limit = 512 * 1024
        self.context.config.lftp.num_max_connections_per_root_file = 2
        self.context.config.lftp.num_max_connections_per_dir_file = 1
        self.context.config.lftp.num_max_parallel_downloads = 3
        self.context.config.controller.interval_ms_local_scan = 10_000
        self.context.config.controller.interval_ms_remote_scan = 10_000

        if phase == "copy":
            mounted_stage = tempfile.TemporaryDirectory(prefix="seedsync-isolation-", dir="/dev/shm")
            self.addCleanup(mounted_stage.cleanup)
            self.context.config.lftp.staging_path = mounted_stage.name
            self.context.config.to_file(os.path.join(self.work_dir, "settings.cfg"))
            self.assertNotEqual(os.stat(mounted_stage.name).st_dev, os.stat(self.local_movies).st_dev)
            self._write_file(self.remote_movies, selected, selected_size)
        else:
            folder = Path(self.remote_movies, selected)
            folder.mkdir()
            self._write_file(folder, "payload.bin", selected_size)
            # Present Final means the folder cannot take an absent-root shortcut.
            Path(self.local_movies, selected).mkdir()
        for remote in (self.remote_movies, self.remote_tv):
            self._allow_group_access(remote)

        held, release = Event(), Event()
        timestamps, sends = {}, []
        if phase == "remote":
            guard = Path(self.temp_dir, "remote-read-guard")
            guard.mkdir(mode=0o777)
            guard.chmod(0o777)
            request, entered, released, finished = (
                guard / key for key in ("request", "entered", "released", "finished")
            )
            helper = Path(self.local_scanfs_path)
            original = helper.read_text(encoding="utf-8").splitlines()[1:]
            q = shlex.quote
            helper.write_text(
                "#!/bin/sh\n"
                f"if [ -f {q(str(request))} ] && [ ! -e {q(str(entered))} ]; then\n"
                '  for arg do\n'
                f'    if [ "$arg" = {q(self.remote_movies)} ]; then\n'
                f"      : > {q(str(entered))}\n"
                "      ticks=0\n"
                f"      while [ ! -f {q(str(released))} ] && [ \"$ticks\" -lt 400 ]; do\n"
                "        sleep 0.02\n"
                "        ticks=$((ticks + 1))\n"
                "      done\n"
                f"      : > {q(str(finished))}\n"
                f"      [ -f {q(str(released))} ] || exit 75\n"
                "    fi\n"
                "  done\n"
                "fi\n"
                + "\n".join(original) + "\n",
                encoding="utf-8",
            )

        self._start_controller()
        controller = self.controller
        self._process_until(lambda: all(controller.scans.reconciled(scope) for scope in (pair, cross)),
                            "Both isolation pairs need initial current scans")
        peer_targets = {
            scope: (name, ModelFile.build_file_id(name, scope),
                    Path(controller._placement_paths.stage(scope), name))
            for scope, name in peers
        }
        selected_stage = Path(controller._placement_paths.stage(pair), selected)
        app = self._authenticated_delete_app()
        native_queue = Lftp.queue
        native_copy = shutil.copyfile
        native_status = Lftp.status
        poll_shapes = {name: [] for _, name in peers}
        queue_command = controller.queue_command
        ingress, drive_stop = [], Event()
        posts = {}

        def observe_ingress(*args, **kwargs):
            result = queue_command(*args, **kwargs)
            ingress.append(time.monotonic())
            return result

        def drive():
            while not drive_stop.is_set():
                controller.process()
                drive_stop.wait(0.01)

        def copy_wait(condition, seconds):
            deadline = time.monotonic() + seconds
            while not condition() and time.monotonic() < deadline:
                if driver.done():
                    driver.result()
                    self.fail("The only Controller loop ended early")
                time.sleep(0.01)
            return condition()

        def post(scope, name, file_id, verb="queue"):
            query = urlencode({"file_id": file_id, "path_pair_id": scope})
            key = scope, name, verb
            started = time.monotonic()
            posts[key] = (started, None, None)
            response = app.post(f"/server/command/{verb}/{quote(name)}?{query}", expect_errors=True)
            posts[key] = (started, time.monotonic(), response.status_int)
            return response

        def observe_send(backend, name, is_dir, **kwargs):
            if name in (selected, same_name, cross_name):
                sends.append((name, kwargs.get("remote_base_dir_path"), time.monotonic()))
            return native_queue(backend, name, is_dir, **kwargs)

        def observe_status(backend, *args, **kwargs):
            result = native_status(backend, *args, **kwargs)
            for record in result or ():
                if record.name not in poll_shapes:
                    continue
                samples = poll_shapes[record.name]
                marks = (record.state.name, record.record_shape, record.record_field_presence)
                if (not samples or marks != samples[-1][1:]) and len(samples) < 12:
                    samples.append((time.monotonic(), *marks))
            return result

        def pause():
            timestamps["hold"] = time.monotonic()
            held.set()
            self.assertTrue(release.wait(9), f"{phase} fixture hold expired")

        def copy_source(src, dst, **kwargs):
            if not held.is_set() and os.path.realpath(src) == str(selected_stage):
                self.assertEqual(selected_size, selected_stage.stat().st_size)
                pause()
            return native_copy(src, dst, **kwargs)

        observations = {scope: [] for scope in peer_targets}
        model_timeline = {scope: [] for scope in peer_targets}
        first_active = {}

        def inspect_progress():
            for scope, (_, file_id, target) in peer_targets.items():
                response = app.get(f"/server/model/v1/pairs/{scope}/roots", expect_errors=True)
                if response.status_int == 503:
                    continue
                self.assertEqual(200, response.status_int, response.text)
                row = next(item for item in response.json["records"] if item["file_id"] == file_id)
                state = row["state"]
                model = (state, row["transferred_size"], row["display_transferred_size"],
                         row["download_progress"], row["downloading_speed"])
                now = time.monotonic()
                if state == "downloading":
                    first_active.setdefault(scope, now)
                timeline = model_timeline[scope]
                if (not timeline or timeline[-1][1:] != model) and len(timeline) < 32:
                    timeline.append((now, *model))
                try:
                    count = target.read_bytes().count(b"\xff")
                except FileNotFoundError:
                    count = 0
                samples = observations[scope]
                # pget can preallocate the final file length. Count distinguishable source
                # bytes on disk; capture the model record independently.
                if (state == "downloading" and 0 < count < peer_size and len(samples) < 2
                        and count > (samples[-1][1] if samples else 0)):
                    samples.append((now, count, *model))
            return all(len(rows) >= 2 for rows in observations.values())

        def model_advances(scope):
            running = [row for row in model_timeline[scope] if row[1] == "downloading"]
            return any(type(later) is int and later > 0 and
                       (type(earlier) is int and later > earlier)
                       for earlier_row, later_row in zip(running, running[1:])
                       for earlier, later in zip(earlier_row[2:5], later_row[2:5]))

        def peers_progress():
            return inspect_progress() and all(model_advances(scope) for scope in peer_targets)

        with ExitStack() as stack:
            stack.enter_context(patch.object(Lftp, "queue", observe_send))
            stack.enter_context(patch.object(Lftp, "status", observe_status))
            requests = stack.enter_context(ThreadPoolExecutor(max_workers=4))
            driver = None
            observed = None
            try:
                if phase == "copy":
                    stack.enter_context(patch.object(shutil, "copyfile", copy_source))
                    queued = requests.submit(post, pair, selected, selected_id)
                    self._process_until(queued.done, "Selected copy payload was not queued")
                    self.assertEqual(200, queued.result().status_int)
                    stack.enter_context(patch.object(controller, "queue_command", observe_ingress))
                    processing = stack.enter_context(ThreadPoolExecutor(max_workers=1))
                    driver = processing.submit(drive)
                    stack.callback(drive_stop.set)
                    self.assertTrue(copy_wait(held.is_set, 6), "Selected physical copy did not enter")
                elif phase == "local":
                    process = controller._Controller__local_scan_process
                    local_group = process._ScannerProcess__scanner
                    scanner = next(scanner for scanner in local_group._MultiPathLocalScanner__scanners
                                   if scanner.path_pair_id == pair)
                    read = scanner.scan

                    def hold_local_read(*args, **kwargs):
                        if not held.is_set():
                            pause()
                        return read(*args, **kwargs)

                    stack.enter_context(patch.object(scanner, "scan", hold_local_read))
                    process.prioritize_scan(pair, require_successor=True)
                    self.assertTrue(held.wait(3), "Selected Local scanner did not enter")
                else:
                    process = controller._Controller__remote_scan_process
                    request.touch()
                    process.prioritize_scan(pair, require_successor=True)
                    deadline = time.monotonic() + 4
                    while not entered.exists() and time.monotonic() < deadline:
                        time.sleep(0.01)
                    self.assertTrue(entered.exists(), "Selected SSH scan did not enter on the source")
                    timestamps["hold"] = time.monotonic()
                    held.set()

                if phase != "copy":
                    with controller._Controller__model_lock:
                        controller.scan_authority.local.discard(pair)
                        if phase == "remote":
                            controller.scan_authority.remote.discard(pair)
                inspect_progress()
                overlap = requests.submit(post, pair, selected, selected_id)
                others = {scope: requests.submit(post, scope, name, file_id)
                          for scope, (name, file_id, _) in peer_targets.items()}
                def peers_answered():
                    return all(reply.done() for reply in others.values())
                if phase == "copy":
                    def requests_entered():
                        inspect_progress()
                        return len(ingress) == 3

                    self.assertTrue(copy_wait(requests_entered, 2), "All authenticated requests must enter")
                    def peers_publish():
                        inspect_progress()
                        return peers_answered()
                    answered_while_held = copy_wait(peers_publish, 1.5)

                    progressed_while_held = answered_while_held and copy_wait(peers_progress, 4)
                    # Keep the actual delayed execution available as a control after release.
                    observed = {
                        "observed_at": time.monotonic(),
                        "ingress": list(ingress),
                        "sends": list(sends),
                        "peers_answered": answered_while_held,
                        "peer_samples": {scope: list(rows) for scope, rows in observations.items()},
                        "overlap_status": overlap.result().status_int if overlap.done() else None,
                    }
                    self.assertFalse(release.is_set())
                    print(f"R10 copy before release hold={timestamps['hold']} {observed!r}", flush=True)
                else:
                    self._process_until(peers_answered, "A disjoint Queue did not complete during the selected hold")
                    deadline = timestamps["hold"] + 7
                    while not peers_progress() and time.monotonic() < deadline:
                        controller.process()
                        time.sleep(0.05)
                    self.assertTrue(peers_progress(), (phase, observations, model_timeline))
                    if phase == "remote":
                        self.assertFalse(finished.exists(), "Native SSH scan stopped waiting before progress")
                selected_sends = [item for item in sends if item[0] == selected]
                if phase == "copy":
                    self.assertEqual(1, len(selected_sends))
                else:
                    self.assertFalse(selected_sends)
                    self.assertIn(selected_id, controller._Controller__deferred_queue_intents)
                    self.assertFalse(overlap.done(), "Overlapping folder Queue escaped the scan fence")
                    stop = requests.submit(post, pair, selected, selected_id, "stop")
                    self._process_until(lambda: stop.done() and overlap.done(), "Stop did not settle selected overlap")
                    self.assertEqual(200, stop.result().status_int)
                    self.assertEqual(409, overlap.result().status_int)
            finally:
                timestamps["release"] = time.monotonic()
                print(f"R10 {phase} sampled physical/model progress {observations!r}, sends {sends!r} "
                      f"hold {timestamps!r}", flush=True)
                print(f"R10 {phase} model sequence {model_timeline!r}, first active {first_active!r}, "
                      f"HTTP posts {posts!r}, native poll shapes {poll_shapes!r}", flush=True)
                release.set()
                if phase == "remote":
                    released.touch()
                if driver is not None and observed is None:
                    drive_stop.set()
            finals = ((Path(self.local_movies, same_name), peer_size), (Path(self.local_tv, cross_name), peer_size))
            if phase == "copy":
                finals += ((Path(self.local_movies, selected), selected_size),)
            def finals_complete():
                return all(path.is_file() and path.stat().st_size == size for path, size in finals)
            try:
                if driver is not None:
                    self.assertTrue(copy_wait(peers_answered, 8), "Peers did not settle after copy release")
                    if not progressed_while_held:
                        self.assertTrue(copy_wait(inspect_progress, 6), "Peers did not receive payload after copy release")
                    print(f"R10 copy after release hold={timestamps!r} sends={sends!r} "
                          f"responses={[reply.result().status_int for reply in others.values()]!r} "
                          f"peer_samples={observations!r}", flush=True)
                for scope, reply in others.items():
                    response = reply.result()
                    self.assertEqual(200, response.status_int, (scope, response.text))
                if phase == "copy":
                    self.assertTrue(progressed_while_held,
                                    "Disjoint native Queue and progress stalled behind selected copy")
                    self.assertEqual(409, observed["overlap_status"])
                    self.assertTrue(copy_wait(finals_complete, 20), "Native payloads did not reach Final after release")
                    self.assertEqual(1, sum(entry[0] == selected for entry in sends))
                else:
                    self._process_until(finals_complete, "Expected completed native payloads did not reach Final")
                    self.assertFalse(any(entry[0] == selected for entry in sends))
                for path, size in finals:
                    self.assertEqual(bytes([255]) * size, path.read_bytes())
                for scope, samples in observations.items():
                    self.assertTrue(timestamps["hold"] < samples[0][0] < samples[1][0] < timestamps["release"])
                    self.assertLess(samples[0][1], samples[1][1])
                    started, responded, _ = posts[(scope, peer_targets[scope][0], "queue")]
                    self.assertTrue(timestamps["hold"] <= started < responded < timestamps["release"])
                    self.assertTrue(started < first_active[scope] <= samples[0][0])
                    self.assertEqual(["downloading", "downloading"], [sample[2] for sample in samples])
                    self.assertEqual(1, sum(entry[0] == peer_targets[scope][0] for entry in sends))
                print(f"R10 {phase} native peers {observations!r}, hold {timestamps!r}", flush=True)
            finally:
                drive_stop.set()

    def test_guarded_queue_survives_unrelated_remote_folder_change(self):
        self._exercise_guarded_queue_during_local_scan("peer_change")

    def test_stop_cancels_guarded_queue_waiting_for_local_scan(self):
        self._exercise_guarded_queue_during_local_scan("stop")

    def test_guarded_queue_rejects_stopped_child_during_local_scan(self):
        self._exercise_guarded_queue_during_local_scan("conflict")

    def test_guarded_queue_rejects_changed_remote_source_during_local_scan(self):
        self._exercise_guarded_queue_during_local_scan("source_change")

    def _exercise_guarded_queue_during_local_scan(self, mode):
        name, complete, leaf = "periodic-folder", "complete.bin", "transfer.bin"
        pair, peer = self.movies_pair_id, self.tv_pair_id
        file_id, peer_id = (ModelFile.build_file_id(name, scope) for scope in (pair, peer))
        child_id = ModelFile.build_file_id(f"{name}/{complete}", pair)
        for remote, size in ((self.remote_movies, 1024 * 1024), (self.remote_tv, 4 * 1024 * 1024)):
            path = Path(remote, name)
            path.mkdir()
            self._write_file(path, leaf, size)
            self._allow_group_access(remote)
        complete_source = Path(self.remote_movies, name, complete)
        witness = b"selected Stage witness" * 1024
        stamp = 1_700_000_000_000_000_000
        complete_source.write_bytes(witness)
        os.utime(complete_source, ns=(stamp, stamp))
        self._allow_group_access(self.remote_movies)
        self.context.config.controller.interval_ms_local_scan = 500
        self.context.config.lftp.rate_limit = 512 * 1024
        self.context.config.lftp.num_max_connections_per_dir_file = 1
        self.context.config.lftp.num_max_parallel_downloads = 2
        saved_path = Path(self.work_dir, "controller-state.json")
        self.controller = Controller(self.context, self.controller_persist, controller_persist_path=str(saved_path))
        controller = self.controller
        stage = Path(controller._placement_paths.stage(pair), name, complete)
        stage.parent.mkdir(parents=True)
        stage.write_bytes(witness)
        os.utime(stage, ns=(stamp, stamp))
        before = stage.stat()
        peer_stage = Path(controller._placement_paths.stage(peer), name, leaf)
        reservation = controller._reserve_move_attempt(child_id)
        self.assertIsNotNone(reservation)

        scanner = controller._Controller__local_scan_process
        native_scanner = scanner._ScannerProcess__scanner
        scan = native_scanner.scan
        arm, held, release = (Event() for _ in range(3))
        pending_floor = []

        def held_scan():
            if arm.is_set() and not held.is_set() and scanner._ScannerProcess__inline_scan_target_path_pair_ids is None:
                pending_floor.append(scanner.root_scan_authority_snapshot(pair))
                held.set()
                self.assertTrue(release.wait(10))
            return scan()

        controller.start()
        app = self._authenticated_delete_app()
        native_queue = controller._Controller__lftp.queue
        selected_calls = []

        def observe_queue(*args, **kwargs):
            if kwargs.get("remote_base_dir_path") == self.remote_movies:
                selected_calls.append(scanner.root_scan_authority_snapshot(pair))
                controller._release_move_attempt(child_id, reservation)
            return native_queue(*args, **kwargs)

        def action(verb, scope):
            query = urlencode({"file_id": ModelFile.build_file_id(name, scope), "path_pair_id": scope})
            return app.post(f"/server/command/{verb}/{name}?{query}", expect_errors=True)

        def peer_progress(after):
            records = controller.get_model_root_updates(peer, [peer_id])["records"]
            return records and (records[0]["transferred_size"] or 0) > after and \
                peer_stage.is_file() and peer_stage.stat().st_size > after

        with patch.object(native_scanner, "scan", held_scan), \
                patch.object(controller._Controller__lftp, "queue", observe_queue), ThreadPoolExecutor(max_workers=2) as pool:
            try:
                self._process_until(lambda: all(controller.scans.reconciled(scope) for scope in (pair, peer)),
                                    "Both source paths must reconcile")
                peer_queue = pool.submit(action, "queue", peer)
                self._process_until(peer_queue.done, "Peer Queue did not settle")
                self.assertEqual(200, peer_queue.result().status_int)
                self._process_until(lambda: peer_progress(0) and controller.scans.reconciled(pair) and
                                    controller._completion_custody().census_current() and
                                    controller.scans.proof(
                                        controller._Controller__model.get_file(file_id), allow_reconciled=True,
                                    ) is not None, "Peer progress and selected Stage custody never coincided")
                old_floor = scanner.root_scan_authority_snapshot(pair)
                arm.set()
                # Keep the accepted model and status snapshot while the real
                # scanner admits its next periodic generation independently.
                self.assertTrue(held.wait(3))
                self.assertTrue(controller._completion_custody().census_current())
                self.assertGreater(pending_floor[0][2], old_floor[2])
                if mode == "conflict":
                    self.controller_persist.stopped_file_names.add(child_id)
                request = pool.submit(action, "queue", pair)
                commands = controller._Controller__command_queue
                with commands.not_empty:
                    self.assertTrue(commands.not_empty.wait_for(
                        lambda: any(command.filename == file_id for command in commands.queue), timeout=3,
                    ))
                self._process_until(lambda: request.done() or file_id in controller._Controller__deferred_queue_intents,
                                    "Selected Queue neither settled nor reserved its scan wait")
                if mode != "conflict":
                    self.assertFalse(request.done(), request.result().text if request.done() else "")
                    waiting = controller._Controller__deferred_queue_intents[file_id]
                    self.assertIsNotNone(getattr(waiting, "staging_scan_wait", None))
                    self.assertNotIn(file_id, controller._pending_queue_attempts())
                    after = peer_stage.stat().st_size
                    self._process_until(lambda: peer_progress(after), "Disjoint peer did not advance while Local scan was held")
                self.assertFalse(selected_calls)
                self.assertTrue(os.path.samestat(before, stage.stat()))
                if saved_path.exists():
                    self.assertNotIn(file_id, ControllerPersist.from_file(saved_path).folder_resume_intents)
                if mode == "peer_change":
                    other = Path(self.remote_movies, "unrelated")
                    other.mkdir()
                    self._write_file(other, "new.bin", 512)
                    self._allow_group_access(str(other))
                    other_id = ModelFile.build_file_id(other.name, pair)
                    self._process_until(
                        lambda: controller._Controller__model_builder.get_remote_source_root(other_id) is not None,
                        "The unrelated Remote change was not admitted while Local was held",
                    )
                    mode = "queue"
                if mode == "stop":
                    stop = pool.submit(action, "stop", pair)
                    self._process_until(lambda: stop.done() and request.done(), "Stop did not retire the waiting Queue")
                    self.assertEqual(200, stop.result().status_int)
                if mode == "source_change":
                    replacement = Path(self.temp_dir, "new-remote-payload")
                    replacement.write_bytes(witness)
                    os.replace(replacement, Path(self.remote_movies, name, leaf))
                    self._process_until(request.done, "New Remote authority did not reject the pending Queue")
                    self.assertIn("staging_scope_changed", request.result().text)
                if mode != "queue":
                    self.assertEqual(409, request.result(timeout=1).status_int)
                    self.assertFalse(selected_calls)
                    self.assertTrue(os.path.samestat(before, stage.stat()))
                release.set()
                if mode == "queue":
                    self._process_until(request.done, "Original Queue did not settle after current Local proof")
                    self.assertEqual(200, request.result().status_int, request.result().text)
                    self.assertEqual(1, len(selected_calls))
                    self.assertGreaterEqual(selected_calls[0][2], pending_floor[0][2])
                    final = Path(self.local_movies, name, complete)
                    self._process_until(final.is_file, "Selected complete leaf did not reach Final")
                    self.assertTrue(os.path.samestat(before, final.stat()))
                    self.assertEqual(witness, final.read_bytes())
            finally:
                release.set()

    def test_prepared_folder_queue_write_allows_peer_progress_before_release(self):
        self._assert_prepared_folder_write_allows_peer_progress(superseded=False)

    def test_prepared_folder_queue_write_refuses_superseded_remote_root(self):
        self._assert_prepared_folder_write_allows_peer_progress(superseded=True)

    def test_prepared_folder_queue_write_corrects_a_lost_dispatch_reservation(self):
        self._assert_prepared_folder_write_allows_peer_progress(superseded=True, late_revision=True)

    def _assert_prepared_folder_write_allows_peer_progress(self, *, superseded, late_revision=False):
        name, leaf, size = "durable-folder", "part.bin", 2 * 1024 * 1024
        first, peer = self.movies_pair_id, self.tv_pair_id
        first_id, peer_id = (ModelFile.build_file_id(name, pair) for pair in (first, peer))
        for parent in (self.remote_movies, self.remote_tv):
            folder = Path(parent, name)
            folder.mkdir()
            self._write_file(folder, leaf, size)
            self._allow_group_access(parent)
        self.context.config.lftp.rate_limit = 512 * 1024
        self.context.config.lftp.num_max_connections_per_dir_file = 1
        self.context.config.lftp.num_max_parallel_downloads = 2
        destination = Path(self.work_dir, "controller-state.json")
        persist = self.controller_persist
        self.controller = Controller(self.context, persist, controller_persist_path=str(destination))
        controller = self.controller
        controller.start()
        self._process_until(lambda: all(controller.scans.reconciled(pair) for pair in (first, peer)),
                            "Both path pairs must reconcile before Queue")
        app = self._authenticated_delete_app()
        stage = Path(controller._placement_paths.stage(peer), name, leaf)
        prepared, release = Event(), Event()
        observed_dispatch = []
        prepare = persist._prepare_file
        submit = controller._Controller__submit_lftp_operation
        plan_current = controller._folder_command_writes().authority.plan_current
        selected_source = controller._folder_resume().selected_remote
        preparation_reads = []
        advanced = []

        @contextmanager
        def held_prepare(path, serialize):
            with prepare(path, serialize) as temporary:
                disk = ControllerPersist.from_file(temporary)
                if Path(path) == destination and first_id in disk.folder_resume_intents and not prepared.is_set():
                    prepared.set()
                    self.assertTrue(release.wait(10))
                yield temporary

        def action(verb, pair):
            query = urlencode({"file_id": ModelFile.build_file_id(name, pair), "path_pair_id": pair})
            return app.post(f"/server/command/{verb}/{name}?{query}", expect_errors=True)

        def verify_durable_dispatch(operation, run, file_id=None, *args, **kwargs):
            if operation == "queue":
                observed_dispatch.append((file_id, file_id in ControllerPersist.from_file(destination).folder_resume_intents))
            return submit(operation, run, file_id, *args, **kwargs)

        def verify_then_advance(authority):
            valid = plan_current(authority)
            if late_revision and valid and authority.source.file_id == first_id and not advanced:
                advanced.append(controller._Controller__pending_queues.next_sequence(first_id))
            return valid

        def count_launch_source(file):
            if file.file_id == first_id and not prepared.is_set():
                preparation_reads.append(file.file_id)
            return selected_source(file)

        def peer_is_growing():
            row = controller.get_model_root_updates(peer, [peer_id])["records"][0]
            return (row["state"] == "downloading" and 0 < (row["transferred_size"] or 0) < size
                    and stage.is_file() and stage.stat().st_size > 0)

        with ThreadPoolExecutor(max_workers=3) as pool, patch.object(persist, "_prepare_file", held_prepare), \
                patch.object(controller, "_Controller__submit_lftp_operation", verify_durable_dispatch), \
                patch.object(FolderResumeStore, "selected_remote", side_effect=count_launch_source), \
                patch.object(FolderWriteAuthority, "plan_current", side_effect=verify_then_advance):
            selected = pool.submit(action, "queue", first)
            try:
                self._process_until(prepared.is_set, "The selected folder save did not reach native preparation")
                self.assertEqual([first_id], preparation_reads)
                unselected = pool.submit(action, "queue", peer)
                self._process_until(unselected.done, "Disjoint Queue did not settle during the selected write")
                self.assertEqual(200, unselected.result().status_int)
                self._process_until(peer_is_growing, "The disjoint scope did not publish physical progress while held")
                self.assertFalse(selected.done())
                self.assertEqual([(peer_id, True)], observed_dispatch)
                self.assertEqual({peer_id}, set(ControllerPersist.from_file(destination).folder_resume_intents))
                if superseded and not late_revision:
                    Path(self.remote_movies, name).rename(Path(self.temp_dir, "removed-source"))
                    self._process_until(lambda: controller._Controller__model_builder.get_remote_source_root(first_id) is None,
                                        "The scanner did not publish removal of the selected Remote root")
                    self.assertFalse(selected.done())
                elif not superseded:
                    stop = pool.submit(action, "stop", first)
                    owner = controller._Controller__folder_writes._pending[first_id]
                    self._process_until(lambda: bool(owner.waiters), "Same-scope Stop did not join the selected owner")
                    self.assertFalse(stop.done())
            finally:
                release.set()
                self._process_until(selected.done, "Selected Queue did not settle after release")
            if superseded:
                self.assertEqual(409, selected.result().status_int)
                self.assertEqual([(peer_id, True)], observed_dispatch)
                if late_revision:
                    self.assertEqual([2], advanced)
                    self._process_until(lambda: first_id not in ControllerPersist.from_file(destination).folder_resume_intents,
                                        "The selected durable write survived its lost dispatch reservation")
            else:
                self._process_until(stop.done, "Selected Stop did not settle")
                self.assertEqual((200, 200), (selected.result().status_int, stop.result().status_int))
                self.assertEqual([(peer_id, True), (first_id, True)], observed_dispatch)
        saved = ControllerPersist.from_file(destination)
        self.assertEqual(not superseded, first_id in saved.stopped_file_names)
        self.assertNotIn(first_id, saved.folder_resume_intents)
        final = Path(self.local_tv, name, leaf)
        self._process_until(lambda: final.is_file(), "The disjoint folder did not reach Final")
        self.assertEqual(bytes([255]) * size, final.read_bytes())

    def test_folder_queue_rechecks_a_timed_out_admission_before_success(self):
        self._exercise_folder_admission("busy")

    def test_folder_queue_cannot_report_success_for_a_changed_admission(self):
        self._exercise_folder_admission("changed")

    def test_expired_folder_admission_does_not_send_or_restart(self):
        self._exercise_folder_admission("expired")

    def _exercise_folder_admission(self, case):
        from controller.queue_admission import QueueStagingAuthority

        name, pair = "queued-series", self.movies_pair_id
        key = ModelFile.build_file_id(name, pair)
        remote = Path(self.remote_movies, name)
        remote.mkdir()
        (remote / "item.bin").write_bytes(b"submitted once")
        self._allow_group_access(self.remote_movies)
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=128, policy={"default": "off", "rules": {"queue.exclusion": "info"}},
        )
        self.context.breadcrumb_trace = trace
        self.addCleanup(trace.close)
        path = Path(self.work_dir, "pending-state.json")
        self.controller = Controller(self.context, self.controller_persist, controller_persist_path=str(path))
        owner = self.controller
        owner.start()
        self._process_until(lambda: owner.scans.reconciled(pair), "Initial scan did not complete")
        app = self._authenticated_delete_app()
        original = FolderWriteAuthority.native_current
        queue = Lftp.queue
        entered, release, checked = Event(), Event(), Event()
        decisions, sent = [], []

        def check(authority, dispatch):
            if dispatch.name == name and not decisions:
                entered.set()
                self.assertTrue(release.wait(5))
                if case == "expired":
                    dispatch.queue_guard.command.queue_deadline_monotonic = time.monotonic() - 1
                verdict = (QueueStagingAuthority.CHANGED if case == "changed"
                           else original(authority, dispatch))
                decisions.append(verdict)
                checked.set()
                return verdict
            verdict = original(authority, dispatch)
            decisions.append(verdict)
            return verdict

        def submit(backend, target, is_dir, **kwargs):
            sent.append(target)
            return queue(backend, target, is_dir, **kwargs)

        with patch.object(FolderWriteAuthority, "native_current", check), patch.object(Lftp, "queue", submit), \
                ThreadPoolExecutor(max_workers=1) as http:
            query = urlencode({"file_id": key, "path_pair_id": pair})
            response = http.submit(app.post, f"/server/command/queue/{name}?{query}", expect_errors=True)
            try:
                self._process_until(entered.is_set, "Missing final admission check")
                self.assertIn(key, ControllerPersist.from_file(path).folder_resume_intents)
                release.set()
                # Leave the real owner idle while its worker waits for permission.
                self.assertTrue(checked.wait(3))
                self.assertFalse(sent)
            finally:
                release.set()
                self._process_until(response.done, "Queue did not settle")
            events = trace.query_events(category="queue.exclusion", limit=128)["events"]
            outcomes = [event["details"] for event in events if event["message"] == "queue_future_outcome"
                        and event["corr_id"] == f"fractional-mtime:{opaque_trace_correlation(key)}"]
            self.assertEqual([decisions[0].value], [row["dispatch_check"] for row in outcomes if "dispatch_check" in row])
            if case in ("changed", "expired"):
                self.assertEqual([QueueStagingAuthority[case.upper()]], decisions)
                self.assertEqual(409, response.result().status_int)
                self.assertFalse(sent)
                self.assertNotIn(key, owner._pending_queue_attempts())
                self._process_until(lambda: key not in ControllerPersist.from_file(path).folder_resume_intents,
                                    "Unsent Queue survived as a saved restart")
                return
            self.assertEqual([QueueStagingAuthority.WORK_LOCK_BUSY, QueueStagingAuthority.CURRENT], decisions)
            self.assertEqual([name], sent)
            self.assertEqual(200, response.result().status_int)
            final = Path(self.local_movies, name, "item.bin")
            self._process_until(final.is_file, "Retried folder did not arrive in Final")
            self.assertEqual(b"submitted once", final.read_bytes())
            self.assertEqual([name], sent)

    def test_authenticated_queue_reports_overdue_persistent_state_before_release(self):
        name, leaf, size = "persist-fenced-folder", "part.bin", 256 * 1024
        first, peer = self.movies_pair_id, self.tv_pair_id
        for parent in (self.remote_movies, self.remote_tv):
            folder = Path(parent, name)
            folder.mkdir()
            self._write_file(folder, leaf, size)
            self._allow_group_access(parent)
        self._start_controller()
        controller, persist = self.controller, self.controller_persist
        self._process_until(lambda: all(controller.scans.reconciled(pair) for pair in (first, peer)),
                            "Both path pairs must reconcile before Queue")
        app = self._authenticated_delete_app()
        ingress = controller._Controller__command_queue
        first_enqueued = Event()

        def action(pair):
            query = urlencode({"file_id": ModelFile.build_file_id(name, pair), "path_pair_id": pair})
            return app.post(f"/server/command/queue/{name}?{query}", expect_errors=True)

        put = ingress.put

        def observe_enqueue(command):
            put(command)
            first_enqueued.set()

        def probe_transaction():
            with persist.try_state_transaction() as acquired:
                return acquired

        with ThreadPoolExecutor(max_workers=3) as pool, self.assertLogs(controller.logger, level="INFO") as logs:
            with persist.state_transaction(), patch.object(ingress, "put", observe_enqueue):
                held_since = time.monotonic()
                request = pool.submit(action, first)
                self.assertTrue(first_enqueued.wait(1))
                process = pool.submit(self._process_until, request.done, "Queue waited for the administrative edit")
                self.assertFalse(pool.submit(probe_transaction).result(timeout=1))
                # An admitted transfer no longer takes the persistent state
                # lock. Keep the deliberate timeout for new commands below.
                process.result(timeout=2)
                self.assertEqual(200, request.result(timeout=1).status_int)
                time.sleep(max(0, held_since + 1.15 - time.monotonic()))
                self.assertFalse(controller._Controller__work_state_lock.overdue_for_caller())
                rejected = pool.submit(action, peer)
                try:
                    busy = rejected.result(timeout=0.5)
                except TimeoutError:
                    busy = None
                held_logs = [row.getMessage() for row in logs.records if "lock=persist_state " in row.getMessage()]
            self.assertIsNotNone(busy, "Disjoint authenticated Queue waited for the held persistent state lock")
            self.assertEqual((503, "Controller is busy"), (busy.status_int, busy.text))
            self.assertEqual(1, sum("exceeded hold limit" in row for row in held_logs))
            self.assertFalse(any("wait_site=RuntimeTurn.run:" in row for row in held_logs), held_logs)
            self.assertTrue(any("contention" in row and "probe_transaction:" in row and
                                "owner_site=TestControllerMultiPath.test_authenticated_queue_reports_overdue_" in row
                                for row in held_logs), held_logs)
            retry = pool.submit(action, peer)
            self._process_until(retry.done, "Peer retry did not settle")
            self.assertEqual(200, retry.result().status_int)
        for pair, local in ((first, self.local_movies), (peer, self.local_tv)):
            self._process_until(lambda: any(file.path_pair_id == pair and file.name == name and
                                            file.state == ModelFile.State.DOWNLOADED
                                            for file in controller.get_model_files()), "Folder did not reach Final")
            self.assertEqual(bytes([255]) * size, Path(local, name, leaf).read_bytes())

    def test_job_storage_refusal_closes_configured_transfer_process(self):
        self.controller = Controller(self.context, self.controller_persist)
        backend = self.controller._Controller__lftp
        self.assertIsInstance(backend, Lftp)
        child = backend._Lftp__process
        self.assertTrue(child.isalive())
        try:
            local = Path(self.local_movies)
            local.rename(local.with_name("held-final"))
            local.write_bytes(b"fixture blocks the configured directory")
            job = ControllerJob(self.context, self.controller, MagicMock())
            job.start()
            job.join(10)
            self.assertFalse(job.is_alive())
            with self.assertRaisesRegex(ControllerError, "Required runtime storage root"):
                job.propagate_exception()
            self.assertFalse(child.isalive())
            self.assertTrue(self.controller._Controller__mp_logger.queue._closed)
        finally:
            if child.isalive():
                backend.force_close()

    def test_authenticated_queue_polls_for_running_after_healthy_empty_with_slow_scan(self):
        self._exercise_empty_poll(before_reply=False)

    def test_authenticated_queue_polls_for_running_while_journal_reply_is_pending(self):
        self._exercise_empty_poll(before_reply=True)

    def _exercise_empty_poll(self, *, before_reply):
        from controller.queue_resets import JournalReset

        name = "pending-mirror"
        pair = self.movies_pair_id
        selected = ModelFile.build_file_id(name, pair)
        source = Path(self.remote_movies, name)
        source.mkdir()
        self._write_file(source, "payload.bin", 4 * 1024 * 1024)
        self._allow_group_access(self.remote_movies)
        config = self.context.config
        config.controller.interval_ms_downloading_scan = 60_000
        config.controller.interval_ms_local_scan = 86_400_000
        config.lftp.rate_limit = "512K"

        self._start_controller()
        owner = self.controller
        self._process_until(lambda: owner.scans.reconciled(pair) and owner._lftp_status.idle_authoritative,
                            "The exact Queue scope needs current scans and an initial idle census")
        initial_idle = owner._lftp_status.adopted
        self.context.args.html_path = self.temp_dir
        store = ApiKeyStore(file_path=os.path.join(self.work_dir, "pending-mirror-api-keys.json"))
        key = store.create_api_key("pending-mirror", ["admin"])
        app = WebTestApp(WebAppBuilder(self.context, owner, AutoQueuePersist(), store).build(),
                         extra_environ={"HTTP_AUTHORIZATION": "Bearer " + key["secret"]})

        native_queue = Lftp.queue
        native_snapshot = Lftp._status_with_private_census
        reset = JournalReset.run
        acknowledged, running = Event(), Event()
        deferred = []
        sent_at = []
        running_at = []

        def finish_reset(check, current):
            if before_reply and check.key == selected:
                # The first RUNNING row must be observable even during a slow reset.
                running.wait(3)
            return reset(check, current)

        def accept_before_native_start(backend, target, is_dir, **kwargs):
            # Delay issuance until after the first actual post-Queue idle read.
            # Both idle and RUNNING are parsed by the real LFTP transport.
            self.assertEqual((name, True, self.remote_movies),
                             (target, is_dir, kwargs["remote_base_dir_path"]))
            deferred.append((backend, target, is_dir, kwargs))

        def poll(backend, **kwargs):
            statuses, healthy, complete = native_snapshot(backend, **kwargs)
            if healthy and complete and not statuses and deferred and (before_reply or acknowledged.is_set()):
                queued_backend, target, is_dir, options = deferred.pop()
                self.assertIs(queued_backend, backend)
                sent_at.append(time.monotonic())
                native_queue(backend, target, is_dir, **options)
            if healthy and complete and any(
                row.file_id == selected and row.type is LftpJobStatus.Type.MIRROR
                and row.state is LftpJobStatus.State.RUNNING for row in statuses
            ):
                running_at.append(time.monotonic())
                running.set()
            return statuses, healthy, complete

        with ThreadPoolExecutor(max_workers=1) as http, patch.object(Lftp, "queue", accept_before_native_start), \
                patch.object(JournalReset, "run", finish_reset), \
                patch.object(Lftp, "_status_with_private_census", poll):
            query = urlencode({"file_id": selected, "path_pair_id": pair})
            response = http.submit(app.post, f"/server/command/queue/{name}?{query}", expect_errors=True)
            response.add_done_callback(lambda _: acknowledged.set())
            # A reset invalidates earlier idle evidence. Observe the actual
            # empty census without waiting for a later, unrelated idle poll.
            self._process_until(lambda: bool(sent_at) and
                                owner._lftp_status.adopted is not None and
                                owner._lftp_status.adopted is not initial_idle and
                                not owner._lftp_status.adopted.statuses,
                                "No native idle census followed the authenticated Queue")
            self.assertEqual(before_reply, not response.done())
            self.assertEqual(1, len(sent_at))

            self.assertIn(selected, owner._pending_queue_attempts())
            deadline = sent_at[0] + 1
            while time.monotonic() < deadline:
                owner.process()
                published = owner._Controller__model.published_file(selected)
                if running_at and response.done() and selected not in owner._pending_queue_attempts() and \
                        published.state is ModelFile.State.DOWNLOADING:
                    break
                time.sleep(0.01)
            self.assertTrue(running_at and running_at[0] < deadline,
                            "The first healthy empty census delayed native MIRROR polling")
            print(f"Native healthy empty to MIRROR/RUNNING: {running_at[0] - sent_at[0]:.3f}s")
            self.assertEqual(200, response.result(timeout=1).status_int)
            self.assertNotIn(selected, owner._pending_queue_attempts())
            self.assertEqual(ModelFile.State.DOWNLOADING, owner._Controller__model.published_file(selected).state)
            self.assertEqual(1, len(sent_at))
            self.assertFalse(deferred)

    def test_folder_reaches_final_during_a_same_pair_mirror(self):
        self._exercise_independent_folder_completion(same_pair=True)

    def test_split_folder_reaches_final_during_a_same_named_peer_mirror(self):
        self._exercise_independent_folder_completion(same_pair=False)

    def test_auto_queue_reaches_final_during_a_same_pair_mirror(self):
        self._exercise_independent_folder_completion(same_pair=True, automatic=True)

    def test_auto_queue_addition_to_completed_folder_waits_for_one_busy_slot(self):
        from controller import AutoQueue, AutoQueuePattern

        pair = self.movies_pair_id
        remote = Path(self.remote_movies, "album")
        final = Path(self.local_movies, "album")
        remote.mkdir()
        (remote / "first.bin").write_bytes(b"first" * 1024)
        self._allow_group_access(self.remote_movies)
        target = ModelFile.build_file_id("album", pair)
        peer = ModelFile.build_file_id("busy.bin", pair)
        held = ModelFile.build_file_id("held.bin", pair)
        self.controller_persist.stopped_file_names.add(held)
        self.context.path_pair_manager.get_pair_by_id(pair).auto_queue = True
        self.context.config.lftp.num_max_parallel_downloads = 1
        self.context.config.lftp.num_max_connections_per_dir_file = 1
        self.context.config.lftp.rate_limit = 512 * 1024
        self._start_controller()
        owner = self.controller
        patterns = AutoQueuePersist()
        for name in ("album", "busy.bin", "held.bin"):
            patterns.add_pattern(AutoQueuePattern(pattern=name))
        automatic = AutoQueue(self.context, patterns, owner)
        stage = Path(owner._placement_paths.stage(pair))

        def wait(predicate, message):
            def tick():
                automatic.process()
                return predicate()
            self._process_until(tick, message)

        def publish(path, payload):
            incoming = Path(self.work_dir, path.name)
            incoming.write_bytes(payload)
            incoming.rename(path)

        def completed(leaf):
            return (final / leaf).is_file() and target not in owner._pending_completions and any(
                row.file_id == target and row.state == ModelFile.State.DOWNLOADED
                for row in owner.get_model_files())

        def jobs():
            # A queued model overlay alone does not establish backend admission.
            return {row.file_id: row.state for row in owner._lftp_status.rows or ()}

        backend = owner._Controller__lftp
        with patch.object(backend, "queue", wraps=backend.queue) as sent:
            wait(lambda: completed("first.bin"), "Initial automatic mirror did not reach Final")
            retained = (final / "first.bin").stat()
            publish(Path(self.remote_movies, "busy.bin"), b"b" * (3 * 1024 * 1024))
            wait(lambda: jobs().get(peer) == LftpJobStatus.State.RUNNING, "Independent job did not occupy the slot")
            publish(remote / "second.bin", b"s" * (1024 * 1024))
            publish(Path(self.remote_movies, "held.bin"), b"stopped")
            wait(lambda: jobs().get(peer) == LftpJobStatus.State.RUNNING and
                 jobs().get(target) == LftpJobStatus.State.QUEUED, "Folder did not join the backend queue")
            self.assertFalse((final / "second.bin").exists())
            wait(lambda: jobs().get(target) == LftpJobStatus.State.RUNNING, "Queued mirror never ran")
            wait(lambda: completed("second.bin"), "New child did not reach Final")
            self.assertTrue(any(row.file_id == held and row.remote_present for row in owner.get_model_files()))
            self.assertEqual(["album", "busy.bin", "album"], [call.args[0] for call in sent.call_args_list])

        self.assertTrue(os.path.samestat(retained, (final / "first.bin").stat()))
        for leaf in ("first.bin", "second.bin"):
            self.assertEqual((remote / leaf).read_bytes(), (final / leaf).read_bytes())
            self.assertFalse((stage / "album" / leaf).exists())
        self.assertEqual(Path(self.remote_movies, "busy.bin").read_bytes(),
                         Path(self.local_movies, "busy.bin").read_bytes())
        self.assertIn(held, self.controller_persist.stopped_file_names)
        self.assertFalse((stage / "held.bin").exists())
        self.assertFalse(Path(self.local_movies, "held.bin").exists())

    def test_deferred_folder_retries_during_a_same_pair_mirror(self):
        self._exercise_independent_folder_completion(same_pair=True, defer_once=True)

    def test_held_folder_stat_allows_same_pair_queue_and_progress(self):
        self._exercise_independent_folder_completion(same_pair=True, hold_stat=True)

    def test_held_folder_stat_allows_cross_pair_queue_and_progress(self):
        self._exercise_independent_folder_completion(same_pair=False, hold_stat=True)

    def test_held_folder_retirement_allows_same_pair_queue_and_progress(self):
        self._exercise_independent_folder_completion(same_pair=True, hold_retirement=True)

    def test_held_folder_retirement_allows_cross_pair_queue_and_progress(self):
        self._exercise_independent_folder_completion(same_pair=False, hold_retirement=True)

    def test_queue_journal_reset_allows_same_pair_progress_and_orders_stop(self):
        self._exercise_held_queue_journal(same_pair=True)

    def test_queue_journal_reset_allows_cross_pair_progress_and_orders_stop(self):
        self._exercise_held_queue_journal(same_pair=False)

    def test_submitted_folder_survives_reset_error_without_duplicate_dispatch(self):
        self._exercise_failed_queue_reset(stop=False)

    def test_submitted_folder_can_stop_and_restart_after_a_reset_error(self):
        self._exercise_failed_queue_reset(stop=True)

    def _exercise_failed_queue_reset(self, *, stop):
        from controller import retirement_journal

        pair, name = self.movies_pair_id, "restart"
        selected = ModelFile.build_file_id(name, pair)
        payload = b"abc" * (1024 * 1024)
        Path(self.remote_movies, name).mkdir()
        Path(self.remote_movies, name, "payload.bin").write_bytes(payload)
        self._allow_group_access(self.remote_movies)
        self.context.config.lftp.rate_limit = 1024 * 1024
        self.context.config.lftp.num_max_connections_per_dir_file = 1
        self.context.config.to_file(os.path.join(self.work_dir, "settings.cfg"))
        path = str(Path(self.work_dir, "controller.json"))
        persist = self.controller_persist
        persist.stopped_file_names.add(selected)
        persist.to_file(path)
        self.controller = owner = Controller(self.context, persist, controller_persist_path=path)
        owner.start()
        self._process_until(lambda: owner.scans.reconciled(pair), "Queue scope did not reconcile")
        app = self._authenticated_delete_app()
        submit = owner._Controller__submit_lftp_operation
        submissions, resets = [], []
        epoch = owner.transfer_lifecycle.epoch(selected)
        original = retirement_journal.reset_settled

        def observe(operation, run, file_id=None, *args, **kwargs):
            accepted = submit(operation, run, file_id, *args, **kwargs)
            if file_id == selected and accepted:
                submissions.append(operation)
            return accepted

        def fault(marker, *args, **kwargs):
            if Path(marker).name == retirement_journal.marker_name(selected) and submissions == ["queue"]:
                resets.append(marker)
                raise OSError("injected post-submission journal error")
            return original(marker, *args, **kwargs)

        def action(verb):
            query = urlencode({"file_id": selected, "path_pair_id": pair})
            request = pool.submit(app.post, f"/server/command/{verb}/{name}?{query}", expect_errors=True)
            self._process_until(request.done, "Queue or Stop did not return")
            return request.result().status_int

        with patch.object(retirement_journal, "reset_settled", fault), \
                patch.object(owner, "_Controller__submit_lftp_operation", observe), ThreadPoolExecutor(1) as pool:
            response = action("queue")
            self.assertTrue(resets)
            self._process_until(lambda: (owner._Controller__model.published_file(selected).transferred_size or 0) > 0,
                                "The submitted transfer did not progress")
            saved = ControllerPersist.from_file(path)
            self.assertEqual((200, epoch + 1, True, False), (
                response, owner.transfer_lifecycle.epoch(selected), selected in saved.folder_resume_intents,
                selected in saved.stopped_file_names))
            self.assertEqual(200, action("queue"))
            self.assertEqual(["queue"], submissions)
            if stop:
                self.assertEqual(200, action("stop"))
                saved = ControllerPersist.from_file(path)
                self.assertIn(selected, saved.stopped_file_names)
                self.assertNotIn(selected, saved.folder_resume_intents)
                self.assertEqual(200, action("queue"))
                self.assertEqual(["queue", "stop", "queue"], submissions)
            final = Path(self.local_movies, name, "payload.bin")
            self._process_until(lambda: final.is_file() and selected not in persist.folder_resume_intents,
                                "The selected transfer did not reach Final and retire its saved identity")
        self.assertEqual(payload, final.read_bytes())
        self.assertFalse(Path(owner._placement_paths.stage(pair), name, "payload.bin").exists())
        self.assertNotIn(selected, ControllerPersist.from_file(path).folder_resume_intents)

    def _exercise_held_queue_journal(self, *, same_pair):
        from controller import retirement_journal
        from types import SimpleNamespace

        selected = self.movies_pair_id
        peer = selected if same_pair else self.tv_pair_id
        root = self.remote_movies if same_pair else self.remote_tv
        key = ModelFile.build_file_id("selected.bin", selected)
        other = ModelFile.build_file_id("other", peer)
        Path(root, "other").mkdir()
        for directory, name in ((self.remote_movies, "selected.bin"), (root, "other/payload.bin")):
            Path(directory, name).write_bytes(b"x" * (4 * 1024 * 1024))
            self._allow_group_access(directory)
        self.context.config.lftp.rate_limit = 512 * 1024
        self.context.config.lftp.num_max_parallel_downloads = 2
        self.context.config.lftp.num_max_connections_per_root_file = 1
        self.context.config.lftp.num_max_connections_per_dir_file = 1
        self.context.config.to_file(os.path.join(self.work_dir, "settings.cfg"))
        self._start_controller()
        owner = self.controller
        self._process_until(lambda: all(owner.scans.reconciled(pair) for pair in {selected, peer}),
                            "Queue sources did not reconcile")
        entered, release = Event(), Event()
        read = retirement_journal.read
        replies = []
        prior = owner.transfer_lifecycle.epoch(key)

        def held(path):
            if Path(path).name == retirement_journal.marker_name(key) and not entered.is_set():
                entered.set()
                self.assertTrue(release.wait(5), "Queue journal reset blocked its own controller")
            return read(path)

        def submit(action, target):
            command = Controller.Command(action, target)
            command.add_callback(SimpleNamespace(
                on_success=lambda: replies.append((target, action)),
                on_failure=lambda *args: replies.append((target, action, args))))
            owner.queue_command(command)

        queue, stop = Controller.Command.Action.QUEUE, Controller.Command.Action.STOP
        with patch.object(retirement_journal, "read", held):
            try:
                submit(queue, key)
                self._process_until(entered.is_set, "Selected reset was not reached")
                submit(stop, key)
                submit(queue, other)
                self._process_until(lambda: (owner._Controller__model.published_file(other).transferred_size or 0) > 0,
                                    "Peer could not start while the selected reset was held")
                self.assertEqual([(other, queue)], replies)
                # Accepted Queue owns any reports already arriving. Stop
                # must still wait for the journal and the Queue receipt.
                self.assertEqual(prior + 1, owner.transfer_lifecycle.epoch(key))
                self.assertTrue(owner._pending_queue_attempts()[key].awaiting_journal)
            finally:
                release.set()
            self._process_until(lambda: len(replies) == 3, "Selected Queue and Stop did not settle")
        self.assertEqual([(other, queue), (key, queue), (key, stop)], replies)
        self.assertEqual(prior + 2, owner.transfer_lifecycle.epoch(key))

    def test_large_split_folder_finishes_during_same_pair_transfers(self):
        self._exercise_independent_folder_completion(same_pair=True, hold_stat=True, retained=2048)

    def test_large_split_folder_finishes_with_only_one_configured_pair(self):
        manager = self.context.path_pair_manager
        manager.collection.remove_pair(self.tv_pair_id)
        self.assertEqual([self.movies_pair_id], [pair.id for pair in manager.get_enabled_pairs()])
        self._exercise_independent_folder_completion(same_pair=True, hold_stat=True, retained=2048)

    def _exercise_independent_folder_completion(
            self, *, same_pair, automatic=False, defer_once=False, hold_stat=False, retained=0, hold_retirement=False):
        selected, name = self.movies_pair_id, "folder"
        other, sibling, root = ((selected, "sibling", self.remote_movies) if same_pair
                                else (self.tv_pair_id, name, self.remote_tv))
        target = ModelFile.build_file_id(name, selected)
        peer = ModelFile.build_file_id(sibling, other)
        remote, final = Path(self.remote_movies, name), Path(self.local_movies, name)
        remote.mkdir()
        Path(root, sibling).mkdir()
        size = 1024 * 1024
        (remote / "payload.bin").write_bytes(b"a" * size)
        Path(root, sibling, "payload.bin").write_bytes(b"b" * (12 * size))
        if hold_stat or hold_retirement:
            Path(root, "new-folder").mkdir()
            Path(root, "new-folder", "new.bin").write_bytes(b"c" * (3 * size))
        if retained:
            final.mkdir()
            for index in range(retained):
                (final / f"retained-{index:04d}").write_bytes(index.to_bytes(4, "little"))
        if not same_pair:
            final.mkdir()
            (remote / "established.bin").write_bytes(b"preserved")
            shutil.copy2(remote / "established.bin", final)
        for source in {root, self.remote_movies}:
            self._allow_group_access(source)
        self.context.config.lftp.rate_limit = 512 * 1024
        self.context.config.lftp.num_max_connections_per_dir_file = 1
        self.context.config.lftp.num_max_parallel_downloads = 2
        if automatic:
            self.context.path_pair_manager.get_pair_by_id(selected).auto_queue = True
        if hold_retirement:
            path = str(Path(self.work_dir, "controller.json"))
            self.controller = Controller(self.context, self.controller_persist, controller_persist_path=path)
            self.controller.start()
        else:
            self._start_controller()
        owner = self.controller
        published = owner._Controller__model.published_file
        attempts = []
        if defer_once:
            execution = type(owner.stage_execution)
            move = execution.move_automatic

            def defer_first(stage, root_name, pair, boundary):
                if (root_name, pair) == (name, selected):
                    attempts.append(time.monotonic())
                    if len(attempts) == 1:
                        return Controller.MoveFromStagingResult.DEFERRED
                return move(stage, root_name, pair, boundary)

            override = patch.object(execution, "move_automatic", defer_first)
            override.start()
            self.addCleanup(override.stop)
        self._process_until(lambda: all(owner.scans.reconciled(pair) for pair in {selected, other}),
                            "Both Queue scopes must have current source and local scans")
        for key in peer, target:
            if automatic and key == target:
                from controller import AutoQueue, AutoQueuePattern

                self._process_until(lambda: published(peer).state == ModelFile.State.DOWNLOADING,
                                    "Manual peer did not start before AutoQueue")
                patterns = AutoQueuePersist()
                patterns.add_pattern(AutoQueuePattern(pattern=name))
                AutoQueue(self.context, patterns, owner).process()
                break
            command = Controller.Command(Controller.Command.Action.QUEUE, key)
            callback = MagicMock()
            command.add_callback(callback)
            owner.queue_command(command)
            self._process_until(lambda: callback.on_success.called or callback.on_failure.called,
                                "Folder Queue did not respond")
            callback.on_success.assert_called_once_with()
            callback.on_failure.assert_not_called()
        self._process_until(lambda: all(published(key).state == ModelFile.State.DOWNLOADING
                                        for key in (target, peer)), "Both mirrors must run together")
        if hold_stat or hold_retirement:
            self._hold_folder_check(peer, other, final / "payload.bin", retirement=target if hold_retirement else None)
        if hold_retirement:
            self._process_until(lambda: target not in owner._Controller__folder_writes,
                                "The retirement receipt did not settle")
            self.assertNotIn(target, self.controller_persist.folder_resume_intents)
            saved = ControllerPersist.from_file(path)
            self.assertNotIn(target, saved.folder_resume_intents)
            self.assertIn(ModelFile.build_file_id("new-folder", other), saved.folder_resume_intents)
        self._process_until(lambda: target in owner._pending_completions or (final / "payload.bin").exists(),
                            "Selected mirror did not retire")
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline and (
                published(target).state != ModelFile.State.DOWNLOADED or target in owner._pending_completions
                or not (final / "payload.bin").is_file()):
            owner.process()
            time.sleep(0.03)
        self.assertEqual(ModelFile.State.DOWNLOADING, published(peer).state)
        self.assertTrue(any(row.file_id == peer and row.state == LftpJobStatus.State.RUNNING
                            for row in owner._lftp_status.rows))
        if defer_once:
            self.assertGreaterEqual(len(attempts), 2, "Deferred placement blocked its own retry")
        self.assertTrue((final / "payload.bin").exists(), "Final waited for the other mirror")
        self.assertEqual(ModelFile.State.DOWNLOADED, published(target).state)
        self.assertNotIn(target, owner._pending_completions)
        self.assertEqual(b"a" * size, (final / "payload.bin").read_bytes())
        self.assertFalse(Path(owner._placement_paths.stage(selected), name, "payload.bin").exists())
        if not same_pair:
            self.assertEqual(b"preserved", (final / "established.bin").read_bytes())
        if retained:
            self.assertEqual(retained + 1, len(list(final.iterdir())))
            self.assertTrue(all((final / f"retained-{index:04d}").read_bytes() == index.to_bytes(4, "little")
                                for index in range(retained)))

    def _hold_folder_check(self, peer, pair, destination, *, retirement):
        from types import SimpleNamespace
        from controller import queue_staging

        owner = self.controller
        published = owner._Controller__model.published_file
        added = ModelFile.build_file_id("new-folder", pair)
        entered, release, accepted = Event(), Event(), Event()
        errors = []
        persist = self.controller_persist
        prepare = persist._prepare_file

        @contextmanager
        def held_retirement(path, serialize):
            with prepare(path, serialize) as staged:
                if not entered.is_set() and retirement not in ControllerPersist.from_file(staged).folder_resume_intents:
                    self.assertIn(retirement, ControllerPersist.from_file(path).folder_resume_intents)
                    entered.set()
                    self.assertTrue(release.wait(9), "Folder retirement was never released")
                yield staged

        def held_stat(path, *args, **kwargs):
            if path == "payload.bin" and "dir_fd" in kwargs:
                entered.set()
                self.assertTrue(release.wait(9), "Folder stat was never released")
            return os.stat(path, *args, **kwargs)

        def observe():
            try:
                self.assertTrue(entered.wait(8), "Never reached the selected folder check")
                before = published(peer).transferred_size or 0
                started = time.monotonic()
                command = Controller.Command(Controller.Command.Action.QUEUE, added)
                command.add_callback(SimpleNamespace(on_success=accepted.set,
                                                     on_failure=lambda *args: errors.append(args)))
                owner.queue_command(command)
                self.assertTrue(accepted.wait(2), f"Queue blocked behind folder check for {time.monotonic()-started:.3f}s")
                elapsed = time.monotonic() - started
                deadline = started + 5
                while time.monotonic() < deadline:
                    prior = published(peer).transferred_size or 0
                    current = published(added).transferred_size or 0
                    if prior > before and 0 < current < 3 * 1024 * 1024:
                        print(f"Queue {elapsed:.3f}s, peer {before}->{prior}, new {current} during held folder check")
                        break
                    time.sleep(0.01)
                else:
                    self.fail("A held folder check prevented disjoint progress")
                self.assertFalse(errors)
                self.assertEqual(retirement is not None, destination.exists())
            finally:
                release.set()

        filesystem = SimpleNamespace(**vars(os))
        filesystem.stat = held_stat
        filesystem.supports_dir_fd = os.supports_dir_fd | {held_stat}
        hold = (patch.object(queue_staging, "os", filesystem) if retirement is None
                else patch.object(persist, "_prepare_file", held_retirement))
        with hold, ThreadPoolExecutor(1) as pool:
            observed = pool.submit(observe)
            self._process_until(observed.done, "Queue observation did not finish")
            observed.result()

    def test_fast_folder_queue_settles_after_children_reach_final(self):
        name, leaf = "fast-folder", "part.bin"
        targets = (
            (self.movies_pair_id, self.remote_movies, self.local_movies, 256 * 1024),
            (self.tv_pair_id, self.remote_tv, self.local_tv, 384 * 1024),
        )
        for _, remote, _, size in targets:
            folder = Path(remote, name)
            folder.mkdir()
            self._write_file(folder, leaf, size)
            self._allow_group_access(remote)
        selected = ModelFile.build_file_id(name, self.tv_pair_id)
        selected_final = Path(self.local_tv, name, leaf)
        first_queue_entered, release_first_queue = Event(), Event()
        selected_queued, selected_running = Event(), Event()
        empty_seen, release_empty = Event(), Event()
        final_ready, poll_timed_out = Event(), Event()
        native_queue = Lftp.queue
        native_snapshot = Lftp._status_with_private_census

        def held_queue(backend, target, is_dir, **kwargs):
            if target == name and kwargs["remote_base_dir_path"] == self.remote_movies:
                first_queue_entered.set()
                self.assertTrue(release_first_queue.wait(7))
            return native_queue(backend, target, is_dir, **kwargs)

        def held_snapshot(backend, *args, **kwargs):
            # Exercise a folder that finishes between polls. Once Queued was
            # observed, let the real transfer and scans run before polling again.
            # A RUNNING observation would transfer ownership to another path.
            if selected_queued.is_set() and not final_ready.wait(7):
                poll_timed_out.set()
            statuses, healthy, census = native_snapshot(backend, *args, **kwargs)
            if healthy and census:
                for row in statuses:
                    if row.file_id == selected:
                        if row.state is LftpJobStatus.State.QUEUED:
                            selected_queued.set()
                        elif row.state is LftpJobStatus.State.RUNNING:
                            selected_running.set()
                if not statuses and selected_queued.is_set() and not empty_seen.is_set():
                    empty_seen.set()
                    if not release_empty.wait(7):
                        poll_timed_out.set()
            return statuses, healthy, census

        self._start_controller()
        owner = self.controller
        self._process_until(lambda: all(owner.scans.reconciled(pair) for pair, *_ in targets),
                            "Both Queue scopes must have current source and local scans")
        self.context.args.html_path = self.temp_dir
        store = ApiKeyStore(file_path=os.path.join(self.work_dir, "fast-folder-api-keys.json"))
        key = store.create_api_key("fast-folder", ["admin"])
        app = WebTestApp(WebAppBuilder(self.context, owner, AutoQueuePersist(), store).build(),
                         extra_environ={"HTTP_AUTHORIZATION": "Bearer " + key["secret"]})
        with ThreadPoolExecutor(max_workers=1) as http, patch.object(Lftp, "queue", held_queue), \
                patch.object(Lftp, "_status_with_private_census", held_snapshot):
            try:
                for pair, *_ in targets:
                    file_id = ModelFile.build_file_id(name, pair)
                    query = urlencode({"file_id": file_id, "path_pair_id": pair})
                    response = http.submit(app.post, f"/server/command/queue/{name}?{query}", expect_errors=True)
                    self._process_until(lambda: first_queue_entered.is_set() and response.done(),
                                        "The exact Queue did not acknowledge")
                    self.assertEqual(200, response.result().status_int)
                release_first_queue.set()
                self._process_until(lambda: selected_queued.is_set() and selected_final.is_file() and
                                    owner._Controller__model_builder.has_verified_final_folder_identity(selected),
                                    "The selected Final scan did not settle between polls")
                final_ready.set()
                self._process_until(empty_seen.is_set, "No authoritative empty poll after Queued")
                self.assertFalse(poll_timed_out.is_set())
                self.assertIn(selected, owner._pending_queue_attempts())
                self.assertEqual(ModelFile.State.QUEUED, owner._Controller__model.published_file(selected).state)
                self.assertFalse(selected_running.is_set())
                self.assertEqual(bytes([255]) * targets[1][3], selected_final.read_bytes())
                release_empty.set()
                for pair, _, local, size in targets:
                    file_id = ModelFile.build_file_id(name, pair)
                    self._process_until(lambda: owner._Controller__model.published_file(file_id).state ==
                                        ModelFile.State.DOWNLOADED,
                                        "Admitted folder did not settle to Final")
                    self.assertEqual(bytes([255]) * size, Path(local, name, leaf).read_bytes())
                self.assertNotIn(selected, owner._pending_queue_attempts())
                self.assertNotIn((name, self.tv_pair_id, "TV"), owner._pending_completions.snapshot().entries)
            finally:
                release_first_queue.set()
                final_ready.set()
                release_empty.set()

    @unittest.skipUnless(shutil.which("rclone"), "requires the Rclone executable")
    def test_rclone_held_launch_allows_peer_progress_and_stop_before_process_return(self):
        self._exercise_rclone_held_launch(wait_for_final=False)

    @unittest.skipUnless(shutil.which("rclone"), "requires the Rclone executable")
    def test_rclone_held_launch_allows_peer_final_before_process_return(self):
        self._exercise_rclone_held_launch(wait_for_final=True)

    @unittest.skipUnless(shutil.which("rclone"), "requires the Rclone executable")
    def test_rclone_held_launch_allows_cross_pair_final_before_process_return(self):
        self._exercise_rclone_held_launch(wait_for_final=True, cross_pair=True)

    def _exercise_rclone_held_launch(self, *, wait_for_final, cross_pair=False):
        import subprocess
        from types import SimpleNamespace
        from transfer import rclone_backend
        from model.transfer import TransferKind, TransferStatus

        if not os.environ.get("SSH_AUTH_SOCK"):
            self.skipTest("Rclone SFTP needs the loaded fixture key in an SSH agent")
        pair = self.tv_pair_id if cross_pair else self.movies_pair_id
        remote = self.remote_tv if cross_pair else self.remote_movies
        selected = ModelFile.build_file_id("held.bin", self.movies_pair_id)
        peer = ModelFile.build_file_id("other", pair)
        Path(self.remote_movies, "held.bin").write_bytes(b"a" * (4 * 1024 * 1024))
        Path(remote, "other").mkdir()
        count = 1 if wait_for_final else 12
        for index in range(count):
            Path(remote, "other", str(index)).write_bytes(bytes([index]) * (128 * 1024))
        self._allow_group_access(self.remote_movies)
        if cross_pair:
            self._allow_group_access(remote)
        self.context.config.lftp.transfer_backend = "rclone"
        self.context.config.lftp.num_max_parallel_downloads = 2
        self.context.config.lftp.num_max_parallel_files_per_download = 1
        self.context.config.lftp.rate_limit = 512
        self._start_controller()
        owner = self.controller
        self._process_until(lambda: owner.scans.reconciled(pair) and owner.scans.reconciled(self.movies_pair_id),
                            "Rclone scope did not reconcile")
        entered, release = Event(), Event()
        starts = []
        exits, copies, jobs = [], [], {}
        backend = owner._Controller__lftp
        poll, queue = backend.poll_transfers, backend.queue

        def submitted(name, *args, **kwargs):
            job = queue(name, *args, **kwargs)
            self.assertNotIn(name, jobs)
            jobs[name] = job
            return job

        def observed():
            result = poll()
            exits.extend(result.exits)
            return result

        def held(command, **kwargs):
            if command[1] == "copyto":
                entered.set()
                if not release.wait(15):
                    raise OSError("the controller did not progress during launch")
                process = subprocess.Popen(command, **kwargs)
                starts.append(process)
                return process
            process = subprocess.Popen(command, **kwargs)
            if command[1] == "copy":
                copies.append(process)
            return process

        def submit(action, key):
            callback = MagicMock()
            command = Controller.Command(action, key)
            command.add_callback(callback)
            owner.queue_command(command)
            self._process_until(lambda: callback.on_success.called or callback.on_failure.called,
                                "Rclone command did not settle")
            callback.on_success.assert_called_once_with()
            callback.on_failure.assert_not_called()

        scoped = SimpleNamespace(**vars(subprocess))
        scoped.Popen = held
        final = Path(self.local_tv if cross_pair else self.local_movies, "other")
        with patch.object(rclone_backend, "subprocess", scoped), patch.object(backend, "poll_transfers", observed), \
                patch.object(backend, "queue", submitted):
            try:
                submit(Controller.Command.Action.QUEUE, selected)
                self.assertTrue(entered.wait(2))
                submit(Controller.Command.Action.QUEUE, peer)
                stage = Path(owner._placement_paths.stage(pair), "other")
                row = owner._Controller__model.published_file
                if wait_for_final:
                    self._process_until(lambda: bool(exits), "The peer did not finish its transfer")
                    self.assertEqual([0], [process.poll() for process in copies])
                    self.assertEqual(TransferKind.MEASURED_FOLDER.value, jobs["other"].kind)
                    self.assertEqual([("other", pair, jobs["other"], "succeeded")],
                                     [(item.name, item.pair, item.identity, item.outcome) for item in exits])
                    deadline = time.monotonic() + 5
                    while time.monotonic() < deadline and (
                            not (final / "0").is_file() or row(peer).state != ModelFile.State.DOWNLOADED):
                        owner.process()
                        time.sleep(.05)
                    state = owner._lftp_status
                    self.assertIs(state.latest, state.adopted)
                    self.assertIs(state.latest.statuses, state.rows)
                    self.assertEqual([(selected, jobs["held.bin"].id, TransferStatus.State.QUEUED)],
                                     [(r.file_id, r.id, r.state) for r in state.rows])
                    self.assertEqual(bytes(128 * 1024), (final / "0").read_bytes())
                    self.assertEqual(ModelFile.State.DOWNLOADED, row(peer).state)
                    self.assertNotIn(peer, owner._pending_completions)
                    self.assertFalse(stage.exists())
                else:
                    self._process_until(lambda: (row(peer).transferred_size or 0) > 0 and
                                        any((stage / str(index)).is_file() for index in range(count)),
                                        "The peer did not publish physical progress while launch was held")
                    self.assertEqual(ModelFile.State.DOWNLOADING, row(peer).state)
                    self.assertLess(row(peer).transferred_size, count * 128 * 1024)
                submit(Controller.Command.Action.STOP, selected)
                self.assertFalse(starts)
            finally:
                release.set()
            self._process_until(lambda: bool(starts) and starts[0].poll() is not None, "A late Rclone process escaped Stop")
        self.assertNotEqual(0, starts[0].returncode)
        self.assertFalse(Path(self.local_movies, "held.bin").exists())
        self._process_until(lambda: all((final / str(index)).is_file() for index in range(count)),
                            "Peer did not reach Final after the selected launch settled")
        for index in range(count):
            self.assertEqual(bytes([index]) * (128 * 1024), (final / str(index)).read_bytes())

    @unittest.skipUnless(shutil.which("rclone"), "requires the Rclone executable")
    def test_authenticated_inline_rclone_folder_queue_reaches_final(self):
        if not os.environ.get("SSH_AUTH_SOCK"):
            self.skipTest("Rclone SFTP needs the loaded fixture key in an SSH agent")
        pair, name, leaf, size = self.movies_pair_id, "inline-folder", "payload.bin", 512 * 1024
        root = Path(self.remote_movies, name)
        root.mkdir()
        self._write_file(root, leaf, size)
        self._allow_group_access(self.remote_movies)
        self.context.config.lftp.transfer_backend = "rclone"
        self._start_controller()
        controller = self.controller
        self.assertIsInstance(controller._Controller__lftp, RcloneTransferBackend)
        self._process_until(lambda: controller.scans.reconciled(pair), "Rclone Queue scope did not reconcile")
        app = self._authenticated_delete_app()
        file_id = ModelFile.build_file_id(name, pair)
        query = urlencode({"file_id": file_id, "path_pair_id": pair})
        submit = controller._Controller__submit_lftp_operation
        queue = controller._Controller__lftp.queue
        with patch.object(controller, "_Controller__submit_lftp_operation", wraps=submit) as owner_submit, \
                patch.object(controller._Controller__lftp, "queue", wraps=queue) as backend_queue, \
                ThreadPoolExecutor(max_workers=1) as http:
            request = http.submit(app.post, f"/server/command/queue/{name}?{query}", expect_errors=True)
            self._process_until(request.done, "Rclone Queue did not acknowledge")
            self.assertEqual(200, request.result().status_int)
            backend_queue.assert_called_once_with(
                name, True,
                remote_base_dir_path=self.remote_movies,
                local_base_dir_path=controller._placement_paths.stage(pair),
            )
            self.assertFalse(any(call.args[0] == "queue" for call in owner_submit.call_args_list))
        final = Path(self.local_movies, name, leaf)
        self._process_until(lambda: final.is_file() and final.stat().st_size == size, "Rclone payload did not reach Final")
        self.assertEqual(bytes([255]) * size, final.read_bytes())

    def test_manual_restart_save_keeps_peer_progress_and_ordered_stop(self):
        self._exercise_manual_restart_save(fail=False)

    def test_failed_manual_restart_save_preserves_the_submitted_job_and_later_stop(self):
        self._exercise_manual_restart_save(fail=True)

    def _exercise_manual_restart_save(self, *, fail):
        pair, name = self.movies_pair_id, "restart"
        selected, other = (ModelFile.build_file_id(item, pair) for item in (name, "peer"))
        for folder in (name, "peer"):
            directory = Path(self.remote_movies, folder)
            directory.mkdir()
            (directory / "payload.bin").write_bytes(b"x" * (6 * 1024 * 1024))
        self._allow_group_access(self.remote_movies)
        self.context.config.lftp.rate_limit = 512 * 1024
        self.context.config.lftp.num_max_connections_per_dir_file = 1
        self.context.config.lftp.num_max_parallel_downloads = 2
        path = str(Path(self.work_dir, "controller.json"))
        persist = self.controller_persist
        persist.stopped_file_names.add(selected)
        persist.to_file(path)
        self.controller = owner = Controller(self.context, persist, controller_persist_path=path)
        owner.start()
        self._process_until(lambda: owner.scans.reconciled(pair), "Queue sources did not reconcile")
        app = self._authenticated_delete_app()
        entered, release = Event(), Event()
        prepare = persist._prepare_file
        submit = owner._Controller__submit_lftp_operation
        submissions = []

        def action(verb, item):
            query = urlencode({"file_id": ModelFile.build_file_id(item, pair), "path_pair_id": pair})
            return app.post(f"/server/command/{verb}/{item}?{query}", expect_errors=True)

        def observe(operation, run, file_id=None, *args, **kwargs):
            if file_id == selected:
                submissions.append(operation)
            return submit(operation, run, file_id, *args, **kwargs)

        @contextmanager
        def hold(filename, serialize):
            with prepare(filename, serialize) as staged:
                saved = ControllerPersist.from_file(staged)
                if (not entered.is_set() and selected in saved.folder_resume_intents
                        and selected not in saved.stopped_file_names):
                    entered.set()
                    self.assertTrue(release.wait(9), "The controller blocked on clearing a Stop marker")
                    if fail:
                        raise OSError("injected restart save failure")
                yield staged

        with patch.object(persist, "_prepare_file", hold), \
                patch.object(owner, "_Controller__submit_lftp_operation", observe), ThreadPoolExecutor(4) as pool:
            queued = pool.submit(action, "queue", name)
            try:
                self._process_until(entered.is_set, "No manual restart save")
                self.assertEqual(["queue"], submissions)
                self.assertFalse(queued.done())
                peer = pool.submit(action, "queue", "peer")
                self._process_until(peer.done, "Peer Queue blocked behind restart save")
                self.assertEqual(200, peer.result().status_int)
                self._process_until(lambda: all((owner._Controller__model.published_file(key).transferred_size or 0) > 0
                                                for key in (selected, other)), "Both transfers must progress during the save")
                duplicate = pool.submit(action, "queue", name)
                self._process_until(lambda: len(owner._Controller__folder_writes._pending[selected].waiters) == 1,
                                    "Duplicate Queue did not join the selected write")
                stopped = pool.submit(action, "stop", name)
                self._process_until(lambda: len(owner._Controller__folder_writes._pending[selected].waiters) == 2,
                                    "Stop did not join the selected write")
                self.assertFalse(stopped.done())
            finally:
                release.set()
            requests = (queued, duplicate, stopped)
            self._process_until(lambda: all(request.done() for request in requests), "Restart and Stop did not settle")
            self.assertEqual([200, 200, 200], [request.result().status_int for request in requests])
        self.assertEqual(["queue", "stop"], submissions)
        saved = ControllerPersist.from_file(path)
        self.assertIn(selected, saved.stopped_file_names)
        self.assertNotIn(selected, saved.folder_resume_intents)
        self.assertIn(other, saved.folder_resume_intents)

    def test_authenticated_manual_folder_queue_clears_only_its_persisted_stop_scope(self):
        name, leaf, size = "selected-folder", "payload.bin", 96 * 1024
        selected, peer = self.movies_pair_id, self.tv_pair_id
        for remote in (self.remote_movies, self.remote_tv):
            source = Path(remote, name)
            source.mkdir()
            self._write_file(source, leaf, size)
            self._allow_group_access(remote)

        file_id = ModelFile.build_file_id(name, selected)
        selected_markers = {file_id, ModelFile.build_file_id(f"{name}/{leaf}", selected)}
        protected = {
            ModelFile.build_file_id(name, peer),
            ModelFile.build_file_id(f"{name}/{leaf}", peer),
            ModelFile.build_file_id(f"{name}-sibling/{leaf}", selected),
            ModelFile.build_file_id(f"{name}/../{leaf}", selected),
            json.dumps([selected, f"{name}/{leaf}"]),
            selected + "\x1f" + name,
            name,
        }
        saved_state = str(Path(self.work_dir, "manual-stop-markers.json"))
        self.controller_persist.stopped_file_names.update(selected_markers | protected)
        self.controller_persist.to_file(saved_state)
        self.controller_persist = ControllerPersist.from_file(saved_state)
        controller = self.controller = Controller(self.context, self.controller_persist,
                                                  controller_persist_path=saved_state)
        controller.start()
        self._process_until(lambda: all(controller.scans.reconciled(scope) for scope in (selected, peer)),
                            "Both native source pairs must reconcile")
        app = self._authenticated_delete_app()
        query = urlencode({"file_id": file_id, "path_pair_id": selected})
        with ThreadPoolExecutor(max_workers=1) as http:
            queued = http.submit(app.post, f"/server/command/queue/{name}?{query}", expect_errors=True)
            self._process_until(queued.done, "Authenticated folder Queue did not return")
            response = queued.result()
            self.assertEqual(200, response.status_int, response.text)

        self.assertEqual(protected, self.controller_persist.stopped_file_names)
        self.assertEqual(protected, ControllerPersist.from_file(saved_state).stopped_file_names)
        final = Path(self.local_movies, name, leaf)
        self._process_until(lambda: final.is_file() and final.stat().st_size == size, "Selected payload did not settle")
        self.assertEqual(bytes([255]) * size, final.read_bytes())
        self.assertFalse(Path(self.local_tv, name, leaf).exists())

    def test_saved_folder_restart_fills_only_the_remaining_pget_gap(self):
        self._resume_pget_ranges(((6, 8),))

    def test_saved_folder_restart_preserves_multiple_separated_pget_gaps(self):
        self._resume_pget_ranges(((7, 8), (14, 16)))

    def test_saved_folder_restart_keeps_work_when_the_base_finishes_first(self):
        self._resume_pget_ranges(((7, 8), (14, 16)), first_missing=128 * 1024)

    def _resume_pget_ranges(self, gaps, first_missing=0):
        from common.lftp_status import parse_lftp_pget_status_bytes

        # Leave enough work for an actual checkpoint after the first burst.
        name, unit = "restart-series", 4 * 1024 * 1024
        key = ModelFile.build_file_id(name, self.movies_pair_id)
        remote = Path(self.remote_movies, name)
        stage = Path(self.local_movies, "incomplete", name)
        remote.mkdir()
        original = os.urandom(16 * unit)
        source = remote / "part.bin"
        source.write_bytes(original)
        os.utime(source, (1_700_000_000, 1_700_000_000))
        self._allow_group_access(self.remote_movies)
        cfg = self.context.config.lftp
        cfg.use_temp_file = True
        cfg.rate_limit = 2 * 1024 * 1024
        self._start_controller()
        self._process_until(lambda: self.controller.scans.reconciled(self.movies_pair_id),
                            "Missing original folder scan")
        identity = self.controller._folder_resume().identity(self.controller._Controller__model.get_file(key))
        self.assertIsNotNone(identity)
        self.controller.exit()
        self.controller = None

        stage.mkdir(parents=True, exist_ok=True)
        payload = stage / "part.bin.lftp"
        checkpoint = stage / "part.bin.lftp.lftp-pget-status"
        partial = bytearray(original)
        first = 4 * unit - first_missing
        partial[first:4 * unit] = bytes(first_missing)
        saved = f"size={16 * unit}\n0.pos={first}\n0.limit={4 * unit}\n"
        for index, (start, end) in enumerate(gaps, 1):
            partial[start * unit:end * unit] = bytes((end - start) * unit)
            saved += f"{index}.pos={start * unit}\n{index}.limit={end * unit}\n"
        payload.write_bytes(partial)
        checkpoint.write_bytes(saved.encode("ascii"))
        self.controller_persist.folder_resume_intents[key] = identity
        target = Path(self.local_movies, name, "part.bin")
        native = Lftp.queue
        sends = []

        def observe(backend, folder, is_dir, **kwargs):
            sends.append((folder, is_dir, checkpoint.read_bytes()))
            return native(backend, folder, is_dir, **kwargs)

        observed = []

        def finished():
            if sends:
                try:
                    current = checkpoint.read_bytes()
                except FileNotFoundError:
                    current = None
                if current and current != sends[0][2]:
                    status = parse_lftp_pget_status_bytes(current)
                    if status is not None and not status.base_only:
                        observed.append(status.covered_size)
            return target.is_file() and not payload.exists() and not checkpoint.exists()

        with patch.object(Lftp, "queue", observe):
            self._start_controller()
            self._process_until(finished, "The saved folder did not resume and finish")
        self.assertEqual([(name, True)], [(folder, directory) for folder, directory, _ in sends])
        restored = sends[0][2]
        expected = (16 - sum(end - start for start, end in gaps)) * unit - first_missing
        self.assertTrue(observed, "No native checkpoints after submission")
        self.assertGreaterEqual(min(observed), expected)
        if not first_missing:
            base = str(4 * unit).encode("ascii")
            self.assertEqual(saved.encode("ascii").replace(base, b"0" * len(base), 2), restored)
        self.assertEqual(expected, parse_lftp_pget_status_bytes(restored).covered_size)
        self.assertEqual(original, target.read_bytes())

    def test_native_startup_resumes_selected_checkpoints_once_with_current_scans(self):
        root_name, nested_name, size = "checkpoint.bin", "release/part.bin", 768 * 1024
        targets = (
            (self.movies_pair_id, self.remote_movies, self.local_movies, nested_name, True),
            (self.tv_pair_id, self.remote_tv, self.local_tv, root_name, True),
            (self.movies_pair_id, self.remote_movies, self.local_movies, root_name, False),
        )
        checkpoints = {}
        stopped_id = ModelFile.build_file_id(root_name, self.movies_pair_id)
        legacy_markers = {
            json.dumps([self.tv_pair_id, root_name]),
            self.tv_pair_id + "\x1f" + root_name,
            ModelFile.build_file_id("other/" + root_name, self.tv_pair_id),
        }
        self.controller_persist.stopped_file_names.update({stopped_id, *legacy_markers})
        for pair, remote, final, name, resume in targets:
            directory, leaf = os.path.split(name)
            source = os.path.join(remote, name)
            stage = os.path.join(final, "incomplete", name)
            os.makedirs(os.path.dirname(source), exist_ok=True)
            os.makedirs(os.path.dirname(stage), exist_ok=True)
            self._write_file(os.path.join(remote, directory), leaf, size)
            offset = size // 4
            self._write_file(os.path.dirname(stage), leaf, offset)
            with open(stage + ".lftp-pget-status", "w", encoding="ascii") as sidecar:
                sidecar.write(f"size={size}\n0.pos={offset}\n0.limit={size}\n")
            file_id = ModelFile.build_file_id(name, pair)
            self.controller_persist.resume_source_identities[file_id] = (size, os.stat(source).st_mtime_ns // 10**9)
            checkpoints[remote, name] = (file_id, source, stage, os.path.join(final, name), os.stat(stage), resume)
        self._allow_group_access(self.remote_movies)
        self._allow_group_access(self.remote_tv)
        self.context.config.lftp.rate_limit = 512 * 1024
        self.context.config.lftp.num_max_connections_per_root_file = 1
        self.context.config.controller.interval_ms_local_scan = 100
        self.context.config.controller.interval_ms_remote_scan = 100
        native_queue = Lftp.queue
        submitted = []

        def verify_resume(backend, name, is_dir, **kwargs):
            file_id, _, stage, _, original, resume = checkpoints[kwargs["remote_base_dir_path"], name]
            self.assertTrue(resume)
            self.assertFalse(is_dir)
            self.assertIs(kwargs["allow_resume"], True)
            self.assertEqual(size, kwargs["expected_size"])
            self.assertTrue(os.path.samestat(original, os.stat(stage)))
            submitted.append(file_id)
            return native_queue(backend, name, is_dir, **kwargs)

        saved_state = os.path.join(self.work_dir, "startup-markers.json")
        self.controller_persist.to_file(saved_state)
        self.controller_persist = ControllerPersist.from_file(saved_state)
        with patch.object(Lftp, "queue", verify_resume):
            self._start_controller()
            controller = self.controller
            expected = {file_id for file_id, _, _, _, _, resume in checkpoints.values() if resume}
            owners = set()

            def settled():
                owners.update(controller._Controller__startup_recovery_owners)
                return controller._startup_recovery.complete and all(
                    os.path.isfile(final) for _, _, _, final, _, resume in checkpoints.values() if resume
                )

            self._process_until(settled, "Native recovery did not place the exact selected checkpoints")
            self.assertEqual(expected, owners)
            self.assertCountEqual(expected, submitted)
            self.assertEqual({stopped_id, *legacy_markers}, self.controller_persist.stopped_file_names)
            for file_id, source, stage, final, original, resume in checkpoints.values():
                if resume:
                    with open(source, "rb") as source_file, open(final, "rb") as payload:
                        self.assertEqual(source_file.read(), payload.read(), file_id)
                    self.assertFalse(os.path.exists(stage))
                else:
                    self.assertFalse(os.path.exists(final))
                    self.assertTrue(os.path.samestat(original, os.stat(stage)))
                    self.assertEqual(size // 4, os.path.getsize(stage))

    def test_relocation_refusal_releases_the_deferred_queue_carrier(self):
        name, leaf = "relocation-collision", "retained.bin"
        pair, peer = self.movies_pair_id, self.tv_pair_id
        file_id, peer_id = (ModelFile.build_file_id(name, key) for key in (pair, peer))
        peer_size = 2 * 1024 * 1024
        self.context.config.lftp.rate_limit = 512 * 1024
        self.context.config.lftp.num_max_connections_per_dir_file = 1
        self._start_controller()
        controller = self.controller
        stage = Path(controller._placement_paths.stage(pair), name, leaf)
        final = Path(self.local_movies, name, leaf)
        source = Path(self.remote_movies, name, leaf)
        content = b"identical verified collision bytes"
        timestamp = 1_700_000_000_000_000_000
        for entry in (stage, final, source):
            entry.parent.mkdir(parents=True, exist_ok=True)
            entry.write_bytes(content)
            os.utime(entry, ns=(timestamp, timestamp))
        self._write_file(source.parent, "remaining.bin", 4096)
        peer_source = Path(self.remote_tv, name, "payload.bin")
        peer_source.parent.mkdir()
        self._write_file(peer_source.parent, peer_source.name, peer_size)
        for root in (self.remote_movies, self.remote_tv):
            self._allow_group_access(root)
        builder = controller._Controller__model_builder
        self._process_until(lambda: all(controller.scans.reconciled(key) for key in (pair, peer))
                            and builder.has_unresolved_staging_collision(file_id),
                            "Local and Remote scanners did not establish the selected Collision")
        self.context.args.html_path = self.temp_dir
        store = ApiKeyStore(file_path=os.path.join(self.work_dir, "relocation-keys.json"))
        key = store.create_api_key("relocation", ["admin"])
        app = WebTestApp(WebAppBuilder(self.context, controller, AutoQueuePersist(), store).build(),
                         extra_environ={"HTTP_AUTHORIZATION": "Bearer " + key["secret"]})
        entered, release = Event(), Event()
        from controller import collision_claim
        compare = collision_claim.compare_leaf
        queue = Lftp.queue
        native_roots = []
        restoring, allow_restore = Event(), Event()
        restore = controller._collisions.restore_cancelled

        def held_restore(cancellation):
            restoring.set()
            self.assertTrue(allow_restore.wait(10))
            return restore(cancellation)


        def held_comparison(*args):
            if args[1] == str(final) and not entered.is_set():
                entered.set()
                self.assertTrue(release.wait(10))
            return compare(*args)

        def observe_queue(backend, target, is_dir, **kwargs):
            if target == name:
                native_roots.append(kwargs["remote_base_dir_path"])
            return queue(backend, target, is_dir, **kwargs)

        def post(selected_pair, selected_id):
            query = urlencode({"file_id": selected_id, "path_pair_id": selected_pair})
            return app.post(f"/server/command/queue/{name}?{query}", expect_errors=True)

        alias = Path(self.temp_dir, "selected-alias")
        alias.symlink_to(self.local_movies, target_is_directory=True)
        existing = self.context.path_pair_manager.get_pair_by_id(pair)
        updated = PathPair(id=pair, name=existing.name, remote_path=existing.remote_path,
                           local_path=str(alias), enabled=True, auto_queue=False)
        peer_stage = Path(controller._placement_paths.stage(peer), name, peer_source.name)
        reserved = False
        with ThreadPoolExecutor(max_workers=2) as http, patch.object(
                collision_claim, "compare_leaf", side_effect=held_comparison,
        ), patch.object(controller._collisions, "restore_cancelled", side_effect=held_restore), patch.object(
                Lftp, "queue", observe_queue,
        ):
            selected = http.submit(post, pair, file_id)
            try:
                self._process_until(entered.is_set, "The selected Queue did not reach actual collision comparison")
                intents = controller._Controller__deferred_queue_intents
                refused = intents[file_id]
                self.assertEqual("collision", refused.phase)
                self.assertFalse(selected.done())
                # The HTTP caller submits the reservation. Keep driving the
                # controller so it can resolve that in-memory decision.
                admission = http.submit(controller.pair_relocations.reserve, existing, updated)
                self._process_until(admission.done, "Relocation admission did not settle")
                admission.result()
                reserved = True
                peer_request = http.submit(post, peer, peer_id)
                self._process_until(peer_request.done, "Disjoint Queue did not settle with the selected reservation held")
                self.assertEqual(200, peer_request.result().status_int)
                self._process_until(lambda: peer_stage.is_file() and 0 < peer_stage.stat().st_size < peer_size,
                                    "The disjoint transfer did not progress")
                release.set()
                self._process_until(selected.done, "The deferred Queue did not meet the relocation barrier")
                self.assertEqual(409, selected.result().status_int)
                self.assertIn("Path pair relocation is in progress", selected.result().text)
                self.assertEqual([self.remote_tv], native_roots)
                self._process_until(restoring.is_set, "The refused claim never began restoring")
                self.assertIs(refused, intents[file_id])
                self.assertTrue(refused.failure_notified)
                self.assertFalse(intents.can_resume(refused))
                # Exercise a scan that ran while the staged name was held
                # privately. It cannot authorize the next Queue after restore.
                self.assertFalse(stage.exists())
                self.assertIsNotNone(refused.prepared_collision_claim)
                scanner = controller._Controller__local_scan_process
                scanner.force_scan(pair)
                self._process_until(lambda: controller.scans.reconciled(pair)
                                    and not builder.has_unresolved_staging_collision(file_id),
                                    "Did not observe the temporary absence during comparison")
                with patch.object(scanner, "pop_results", return_value=[]):
                    allow_restore.set()
                    self._process_until(lambda: file_id not in intents, "Restored claim kept its refused Queue")
                    self.assertEqual(content, stage.read_bytes())
                    controller.pair_relocations.release(pair)
                    reserved = False
                    retry = http.submit(post, pair, file_id)
                    self._process_until(lambda: file_id in intents or retry.done()
                                        or file_id in controller._pending_queue_attempts(),
                                        "Retry did not reach admission")
                    self.assertNotIn(file_id, controller._pending_queue_attempts())
                    self.assertFalse(retry.done())
            finally:
                allow_restore.set()
                release.set()
                if reserved:
                    controller.pair_relocations.release(pair)
            self._process_until(retry.done, "A fresh Queue did not settle after the relocation reservation was released")
            self.assertEqual(200, retry.result().status_int)
            self.assertFalse(stage.exists(), "Queue reused a scan from before the cancelled claim was restored")
            remaining = final.with_name("remaining.bin")
            other_final = Path(self.local_tv, name, peer_source.name)
            self._process_until(lambda: remaining.is_file() and other_final.is_file(), "The selected and peer transfers did not reach Final")
            self.assertEqual(content, final.read_bytes())
            self.assertEqual(bytes([255]) * 4096, remaining.read_bytes())
            self.assertEqual(bytes([255]) * peer_size, other_final.read_bytes())
            self._process_until(lambda: file_id not in controller._pending_queue_attempts(),
                                "Completed Queue retained a synthetic job")
            self.assertEqual([self.remote_tv, self.remote_movies], native_roots)

    def _process_until(self, predicate, message: str):
        for _ in range(400):
            self.controller.process()
            if predicate():
                return
            time.sleep(0.05)
        self.fail(message)

    def _wait_for_duplicate_roots(self):
        for _ in range(400):
            self.controller.process()
            if len([
                file for file in self.controller.get_model_files()
                if file.name == self.duplicate_name
            ]) == 2:
                return
            time.sleep(0.05)
        self.fail("Timed out waiting for duplicate multi-path roots to scan")

    def _get_model_file_by_pair(self, path_pair_id: str):
        for model_file in self.controller.get_model_files():
            if model_file.name == self.duplicate_name and model_file.path_pair_id == path_pair_id:
                return model_file
        return None

    def test_scan_keeps_duplicate_top_level_names_per_path_pair(self):
        self._start_controller()
        self._wait_for_duplicate_roots()

        duplicate_files = [
            file for file in self.controller.get_model_files()
            if file.name == self.duplicate_name
        ]

        self.assertEqual(2, len(duplicate_files))
        self.assertEqual(
            {self.movies_pair_id, self.tv_pair_id},
            {file.path_pair_id for file in duplicate_files}
        )
        self.assertEqual(
            {"Movies", "TV"},
            {file.path_pair_name for file in duplicate_files}
        )
        self.assertEqual(
            {file.file_id for file in duplicate_files},
            {
                "[\"movies\",\"dup\"]",
                "[\"tv\",\"dup\"]",
            }
        )

    def test_completed_delete_result_does_not_hold_peer_queue_and_progress(self):
        delete_name = self.duplicate_name
        self._write_file(self.local_movies, delete_name, 16)
        self._write_file(self.remote_tv, self.duplicate_name, 1024 * 1024)
        self.context.config.lftp.rate_limit = 512 * 1024
        self._start_controller()
        self._wait_for_duplicate_roots()
        self._process_until(
            lambda: self.controller.scans.reconciled(self.movies_pair_id)
            and self.controller.scans.reconciled(self.tv_pair_id),
            "Both pairs must have authoritative scans before dispatch",
        )
        selected = self._get_model_file_by_pair(self.movies_pair_id)
        stage = self.controller._placement_paths.stage(self.movies_pair_id)
        self.assertIsNotNone(stage)
        self._write_file(stage, delete_name, 16)
        delete = Controller.Command(Controller.Command.Action.DELETE_LOCAL, selected.file_id)
        callback = MagicMock()
        delete.add_callback(callback)
        entered_receipt, release_receipt = Event(), Event()
        native_receipt = DeleteLocalProcess.read_report

        def held_native_receipt(process):
            entered_receipt.set()
            assert release_receipt.wait(5)
            return native_receipt(process)

        self.addCleanup(release_receipt.set)
        self.controller.queue_command(delete)
        with patch.object(DeleteLocalProcess, "read_report", held_native_receipt):
            self._process_until(
                entered_receipt.is_set,
                "Delete Local did not begin reading its native receipt",
            )
        wrapper, = self.controller._Controller__command_processes
        wrapper.process.join(timeout=5)
        self.assertEqual(0, wrapper.process.exitcode)
        self.assertFalse(os.path.exists(os.path.join(stage, delete_name)))
        self.assertFalse(os.path.exists(os.path.join(self.local_movies, delete_name)))
        result = wrapper.delete_local_result
        self.assertIsNotNone(result)

        class HeldResult:
            released = False
            attempts = 0

            def poll(self):
                self.attempts += 1
                return self.released and result.poll()

            def recv(self):
                return result.recv()

            def close(self):
                result.close()

        held_result = HeldResult()
        wrapper.delete_local_result = held_result

        overlapping = Controller.Command(Controller.Command.Action.QUEUE, selected.file_id)
        overlapping_callback = MagicMock()
        overlapping.add_callback(overlapping_callback)
        self.controller.queue_command(overlapping)
        peer = self._get_model_file_by_pair(self.tv_pair_id)
        app = self._authenticated_delete_app()
        peer_query = urlencode({"file_id": peer.file_id, "path_pair_id": self.tv_pair_id})
        requests = ThreadPoolExecutor(max_workers=1)
        self.addCleanup(requests.shutdown)
        queue = requests.submit(app.post, f"/server/command/queue/{delete_name}?{peer_query}")
        duplicate = Controller.Command(Controller.Command.Action.DELETE_LOCAL, selected.file_id)
        duplicate_callback = MagicMock()
        duplicate.add_callback(duplicate_callback)
        try:
            self.controller.process()
            self.assertTrue(entered_receipt.wait(2))
            self.assertIn(wrapper, self.controller._Controller__command_processes)
            overlapping_callback.on_failure.assert_called_once_with(
                "Local deletion is still pending; Queue was rejected", 409,
            )
            self._process_until(
                lambda: queue.done() and
                0 < (self._get_model_file_by_pair(self.tv_pair_id).local_size or 0) < peer.remote_size,
                "The peer must Queue and publish positive progress while the native receipt is held",
            )
            self.assertEqual(200, queue.result().status_int)
            self.assertEqual(f"Queued file '{delete_name}'", queue.result().text)
            self.assertIn(wrapper, self.controller._Controller__command_processes)
            callback.on_success.assert_not_called()
            callback.on_failure.assert_not_called()
            release_receipt.set()
            self._process_until(
                lambda: callback.on_success.called and held_result.attempts > 0,
                "Delete Local must signal after worker confirmation before the optional report",
            )
            callback.on_success.assert_called_once_with()
            self.assertIn(wrapper, self.controller._Controller__command_processes)
            self.controller.queue_command(duplicate)
            duplicate_callback.on_success.assert_not_called()
        finally:
            release_receipt.set()
            held_result.released = True
        self._process_until(
            lambda: wrapper not in self.controller._Controller__command_processes,
            "Completed Delete Local must retire after the result is released",
        )
        self.controller.process()
        callback.on_success.assert_called_once_with()
        callback.on_failure.assert_not_called()
        duplicate_callback.on_success.assert_called_once_with()
        duplicate_callback.on_failure.assert_not_called()

    def test_held_delete_target_proof_allows_authenticated_peer_queue(self):
        self._assert_peer_queue_while_delete_is_held()

    def test_held_absent_delete_proof_allows_authenticated_peer_queue(self):
        self._assert_peer_queue_while_delete_is_held(metadata_repair=True)

    def test_held_delete_native_start_allows_authenticated_peer_folder_queue(self):
        self._assert_peer_queue_while_delete_is_held(native_start=True)

    def _assert_peer_queue_while_delete_is_held(self, *, native_start=False, metadata_repair=False):
        name = self.duplicate_name
        if metadata_repair:
            selected_id = ModelFile.build_file_id(name, self.movies_pair_id)
            self.controller_persist.move_failure_counts[selected_id] = 4
        else:
            self._write_file(self.local_movies, name, 16)
        if native_start:
            peer_root = os.path.join(self.remote_tv, name)
            os.unlink(peer_root)
            os.mkdir(peer_root)
            self._write_file(peer_root, "payload.bin", 1024 * 1024)
        else:
            self._write_file(self.remote_tv, name, 1024 * 1024)
        self.context.config.lftp.rate_limit = 512 * 1024
        self._start_controller()
        self._wait_for_duplicate_roots()
        self._process_until(
            lambda: all(self.controller.scans.reconciled(pair) for pair in (
                self.movies_pair_id, self.tv_pair_id,
            )),
            "The selected Delete and peer Queue must start with reconciled pairs",
        )
        selected = self._get_model_file_by_pair(self.movies_pair_id)
        peer = self._get_model_file_by_pair(self.tv_pair_id)
        if metadata_repair:
            self.assertEqual(ModelFile.State.MOVE_FAILED, selected.state)
            self.assertFalse(selected.local_present)
            self.assertIsNone(selected.local_size)
        stage = self.controller._placement_paths.stage(self.movies_pair_id)
        selected_path = os.path.join(self.local_movies, name)
        if not metadata_repair:
            self._write_file(stage, f"{name}.lftp-pget-status", 8)
        sidecar = os.path.join(stage, f"{name}.lftp-pget-status")
        app = self._authenticated_delete_app()
        selected_query = urlencode({"file_id": selected.file_id, "path_pair_id": self.movies_pair_id})
        peer_query = urlencode({"file_id": peer.file_id, "path_pair_id": self.tv_pair_id})
        entered, release, stop = Event(), Event(), Event()
        read_artifacts = Lftp.get_safe_file_artifact_delete_paths
        start_process = BaseProcess.start

        def held_artifact_read(local_dir, relative_name):
            if (local_dir, relative_name) == (stage, name):
                entered.set()
                assert release.wait(12)
            return read_artifacts(local_dir, relative_name)

        def held_native_start(process):
            if isinstance(process, DeleteLocalProcess):
                entered.set()
                assert release.wait(12)
            return start_process(process)

        def run_controller():
            while not stop.is_set():
                self.controller.process()
                stop.wait(0.03)

        hold = (patch.object(BaseProcess, "start", held_native_start) if native_start else
                patch.object(Lftp, "get_safe_file_artifact_delete_paths", side_effect=held_artifact_read))
        boundary = "native start" if native_start else "target proof"
        with hold, ThreadPoolExecutor(max_workers=3) as executor:
            cycle = executor.submit(run_controller)
            delete = executor.submit(app.delete, f"/server/command/delete_local/{name}?{selected_query}")
            duplicate = None
            try:
                self.assertTrue(entered.wait(5), f"Delete did not enter {boundary}")
                with self.controller_persist.try_state_transaction() as persist_available:
                    work_available = self.controller._Controller__work_state_lock.acquire(blocking=False)
                    if work_available:
                        self.controller._Controller__work_state_lock.release()
                queue = executor.submit(app.post, f"/server/command/queue/{name}?{peer_query}")
                try:
                    self.assertEqual(200, queue.result(timeout=3).status_int)
                except TimeoutError:
                    self.fail(f"Peer Queue waited for Delete {boundary}, persist={persist_available}, work={work_available}")
                deadline = time.monotonic() + 3
                while time.monotonic() < deadline:
                    current = self._get_model_file_by_pair(self.tv_pair_id)
                    if 0 < (current.local_size or 0) < peer.remote_size:
                        break
                    time.sleep(0.03)
                else:
                    self.fail(f"Peer did not publish positive progress while Delete {boundary} was held")
                self.assertFalse(delete.done())
                self.assertEqual(not metadata_repair, os.path.isfile(selected_path))
                self.assertEqual(not metadata_repair, os.path.isfile(sidecar))
                if metadata_repair:
                    self.assertEqual(4, self.controller_persist.move_failure_counts[selected.file_id])
                overlapping = executor.submit(app.post, f"/server/command/queue/{name}?{selected_query}", status=409)
                self.assertEqual("Local deletion is still pending; Queue was rejected", overlapping.result(timeout=3).text)
                duplicate = executor.submit(app.delete, f"/server/command/delete_local/{name}?{selected_query}")
                deadline = time.monotonic() + 2
                while time.monotonic() < deadline:
                    with self.controller._Controller__command_flow_lock:
                        processes = self.controller._Controller__command_processes
                        pending = ([owner.command for owner in processes]
                                   if native_start else processes.admissions.parked_commands())
                        if any(command.filename == selected.file_id and len(command.callbacks) == 2 for command in pending):
                            break
                    time.sleep(0.03)
                else:
                    self.fail(f"Duplicate Delete did not attach during the exact held {boundary}")
                self.assertFalse(duplicate.done())
            finally:
                release.set()
                try:
                    self.assertEqual(200, delete.result(timeout=6).status_int)
                    if duplicate is not None:
                        self.assertEqual(200, duplicate.result(timeout=6).status_int)
                    if native_start and duplicate is not None:
                        peer_payload = os.path.join(self.local_tv, name, "payload.bin")
                        deadline = time.monotonic() + 8
                        while not os.path.isfile(peer_payload) and time.monotonic() < deadline:
                            time.sleep(0.03)
                        with open(peer_payload, "rb") as stream:
                            self.assertEqual(bytes([255]) * (1024 * 1024), stream.read())
                finally:
                    stop.set()
                    cycle.result(timeout=5)
        self.assertFalse(os.path.exists(selected_path))
        self.assertFalse(os.path.exists(sidecar))
        if metadata_repair:
            self.assertNotIn(selected.file_id, self.controller_persist.move_failure_counts)

    def test_authenticated_delete_local_ambiguous_stage_proof_is_read_only(self):
        name = self.duplicate_name
        self._write_file(self.local_movies, name, 16)
        self._write_file(self.local_tv, name, 32)
        self._start_controller()
        self._wait_for_duplicate_roots()
        self._process_until(
            lambda: self.controller.scans.reconciled(self.movies_pair_id),
            "Selected pair must have current scans",
        )
        selected = self._get_model_file_by_pair(self.movies_pair_id)
        stage = self.controller._placement_paths.stage(self.movies_pair_id)
        expected = {
            os.path.join(stage, name): b"direct",
            os.path.join(stage, f"{name}.lftp-pget-status"): b"direct-map",
            os.path.join(stage, f"{name}.lftp"): b"temporary",
            os.path.join(stage, f"{name}.lftp.lftp-pget-status"): b"temporary-map",
        }
        for path, payload in expected.items():
            with open(path, "wb") as stream:
                stream.write(payload)
        expected[os.path.join(self.local_movies, name)] = bytes([255]) * 16
        expected[os.path.join(self.local_tv, name)] = bytes([255]) * 32
        app = self._authenticated_delete_app()
        query = urlencode({"file_id": selected.file_id, "path_pair_id": self.movies_pair_id})
        with ThreadPoolExecutor(max_workers=1) as executor:
            request = executor.submit(app.delete, f"/server/command/delete_local/{name}?{query}", status=409)
            self._process_until(request.done, "Delete did not reject ambiguous staging proof")
            self.assertEqual("Delete Local has ambiguous local partial artifacts", request.result().text)
        self.assertNotIn(selected.file_id, self.controller_persist.stopped_file_names)
        self.assertEqual([], list(self.controller._Controller__command_processes))
        for path, payload in expected.items():
            with open(path, "rb") as stream:
                self.assertEqual(payload, stream.read())

    def test_scanner_auto_purge_held_lookup_allows_authenticated_peer_queue(self):
        name = self.duplicate_name
        os.unlink(os.path.join(self.remote_movies, name))
        self._write_file(self.remote_tv, name, 1024 * 1024)
        self.context.config.lftp.rate_limit = 512 * 1024
        self._start_controller()
        self._process_until(
            lambda: self._get_model_file_by_pair(self.tv_pair_id) is not None
            and all(self.controller.scans.reconciled(pair) for pair in (
                self.movies_pair_id, self.tv_pair_id,
            )),
            "The exact empty selected source and the peer must have reconciled scans",
        )
        self.assertIsNone(self._get_model_file_by_pair(self.movies_pair_id))
        peer = self._get_model_file_by_pair(self.tv_pair_id)
        target = os.path.join(self.local_movies, name)
        app = self._authenticated_delete_app()
        query = urlencode({"file_id": peer.file_id, "path_pair_id": self.tv_pair_id})
        entered, release, stop = Event(), Event(), Event()

        def held_lookup(native):
            def lookup(path, *args, **kwargs):
                if path == target:
                    frame = sys._getframe(1)
                    for _ in range(6):
                        if frame is None:
                            break
                        if frame.f_code.co_filename.endswith("delete_plan.py"):
                            entered.set()
                            assert release.wait(10)
                            break
                        frame = frame.f_back
                return native(path, *args, **kwargs)
            return lookup

        def run_controller():
            while not stop.is_set():
                self.controller.process()
                stop.wait(0.03)

        with patch.object(os, "stat", held_lookup(os.stat)), patch.object(os, "lstat", held_lookup(os.lstat)), \
                ThreadPoolExecutor(max_workers=2) as executor:
            self._write_file(self.local_movies, name, 0)
            self.controller._Controller__local_scan_process.force_scan(self.movies_pair_id)
            cycle = executor.submit(run_controller)
            try:
                self.assertTrue(entered.wait(7), "The native scanner did not authorize the selected auto-purge")
                with self.controller_persist.try_state_transaction() as persist_available:
                    pass
                request = executor.submit(app.post, f"/server/command/queue/{name}?{query}")
                try:
                    self.assertEqual(200, request.result(timeout=3).status_int)
                except TimeoutError:
                    self.fail(f"Peer Queue waited for auto-purge lookup, persist={persist_available}")
                persist_deadline = time.monotonic() + 1
                while not persist_available and time.monotonic() < persist_deadline:
                    with self.controller_persist.try_state_transaction() as persist_available:
                        pass
                    if not persist_available:
                        time.sleep(0.01)
                self.assertTrue(persist_available)
                deadline = time.monotonic() + 3
                while time.monotonic() < deadline:
                    if 0 < (self._get_model_file_by_pair(self.tv_pair_id).local_size or 0) < peer.remote_size:
                        break
                    time.sleep(0.03)
                else:
                    self.fail("Peer did not publish progress while auto-purge lookup was held")
                self.assertEqual(0, os.path.getsize(target))
            finally:
                release.set()
                try:
                    deadline = time.monotonic() + 8
                    peer_final = os.path.join(self.local_tv, name)
                    while (os.path.exists(target) or not os.path.isfile(peer_final)
                           or self._get_model_file_by_pair(self.movies_pair_id) is not None) \
                            and time.monotonic() < deadline:
                        time.sleep(0.03)
                    self.assertFalse(os.path.exists(target))
                    self.assertIsNone(self._get_model_file_by_pair(self.movies_pair_id))
                    self.assertNotIn(ModelFile.build_file_id(name, self.movies_pair_id),
                                     self.controller_persist.stopped_file_names)
                    with open(peer_final, "rb") as stream:
                        self.assertEqual(bytes([255]) * peer.remote_size, stream.read())
                finally:
                    stop.set()
                    cycle.result(timeout=5)

    def test_pending_future_does_not_hold_same_and_other_pair_folder_settlement(self):
        root_name = "peer-folder"
        total_size = 1024 * 1024
        for remote in (self.remote_movies, self.remote_tv):
            path = os.path.join(remote, root_name)
            os.mkdir(path)
            self._write_file(path, "payload.bin", total_size)
        self.context.config.lftp.rate_limit = 512 * 1024
        self._start_controller()
        pairs = self.movies_pair_id, self.tv_pair_id
        self._process_until(
            lambda: all(self.controller.scans.reconciled(pair) for pair in pairs),
            "Both paths must have current source and local scans",
        )

        held = Future()
        self.assertTrue(held.set_running_or_notify_cancel())
        held_file = ModelFile.build_file_id(self.duplicate_name, self.movies_pair_id)
        operation = _LftpOperation("queue", held, held_file, operation_sequence=1)
        self.controller._Controller__pending_queues._revisions[held_file] = 1
        self.controller._Controller__lftp_owner._operations.append(operation)

        def find(file_id):
            return next(file for file in self.controller.get_model_files() if file.file_id == file_id)

        def queue_command(action, file_id):
            command = Controller.Command(action, file_id)
            callback = MagicMock()
            command.add_callback(callback)
            self.controller.queue_command(command)
            return callback

        try:
            for pair in pairs:
                file_id = ModelFile.build_file_id(root_name, pair)
                self.assertEqual(total_size, find(file_id).remote_size)
                queue = queue_command(Controller.Command.Action.QUEUE, file_id)
                self._process_until(
                    lambda: queue.on_success.called and 0 < (find(file_id).local_size or 0) < total_size,
                    f"The folder in {pair} must Queue and publish positive bytes before the held Future completes",
                )
                stop = queue_command(Controller.Command.Action.STOP, file_id)
                self._process_until(
                    lambda: stop.on_success.called and find(file_id).explicitly_stopped and
                    find(file_id).state == ModelFile.State.DEFAULT,
                    f"The folder in {pair} must Stop with authoritative membership",
                )
                for callback in (queue, stop):
                    callback.on_success.assert_called_once_with()
                    callback.on_failure.assert_not_called()
                self.assertFalse(held.done())
                self.assertIn(operation, self.controller._Controller__lftp_owner._operations)
        finally:
            held.set_result(True)
        self.controller.process()
        self.assertNotIn(operation, self.controller._Controller__lftp_owner._operations)

    def test_authenticated_queue_refuses_unsafe_transfer_path_before_admission(self):
        # Linux can store this literal name, but Queue interprets backslashes
        # as transfer path separators and must reject the parent component.
        name = r"sample\..\leaf.bin"
        self._write_file(self.remote_movies, name, 1024)
        self._allow_group_access(self.remote_movies)
        self._start_controller()
        controller = self.controller
        pair = self.movies_pair_id
        file_id = ModelFile.build_file_id(name, pair)
        self._process_until(lambda: controller.scans.reconciled(pair) and any(
            identity[0] == file_id for identity in controller.command_targets.identities()
        ), "The unsafe transfer name must be visible to the normal Queue endpoint")
        starts = controller.download_starts
        starts.arm(file_id, pair)
        starts.suppress(file_id)
        previous = starts.snapshot(file_id)
        self.assertEqual("suppressed", previous.state)
        app = self._authenticated_delete_app()
        encoded = quote(quote(name, safe=""), safe="")
        url = f"/server/command/queue/{encoded}?{urlencode({'file_id': file_id})}"
        with ThreadPoolExecutor(max_workers=1) as http:
            request = http.submit(app.post, url, expect_errors=True)
            self._process_until(request.done, "Queue path refusal did not return")
        self.assertEqual(500, request.result().status_int)
        self.assertEqual("Transfer backend error: Model file path must be a safe relative path", request.result().text)
        self.assertEqual(0, controller._Controller__pending_queues.sequence(file_id))
        self.assertNotIn(file_id, controller._pending_queue_attempts())
        self.assertNotIn(file_id, self.controller_persist.folder_resume_intents)
        self.assertIs(previous, starts.snapshot(file_id))

    def test_authenticated_folder_stop_preserves_same_name_peer_during_native_kill(self):
        name, leaf = "stop-folder", "part.bin"
        size = 3 * 1024 * 1024
        for root, length in ((self.remote_movies, 3 * size), (self.remote_tv, size)):
            path = os.path.join(root, name)
            os.mkdir(path)
            self._write_file(path, leaf, length)
            self._allow_group_access(root)
        self.context.config.lftp.rate_limit = 512 * 1024
        self.context.config.lftp.num_max_connections_per_dir_file = 1
        self.context.config.lftp.num_max_parallel_downloads = 2
        self._start_controller()
        controller = self.controller
        app = self._authenticated_delete_app()
        selected, peer = self.movies_pair_id, self.tv_pair_id
        peer_stage = os.path.join(controller._placement_paths.stage(peer), name, leaf)
        peer_final = os.path.join(self.local_tv, name, leaf)
        entered, release = Event(), Event()
        kill = Lftp.kill
        kills = []

        def held_kill(backend, target, path_pair_id=None, **kwargs):
            self.assertEqual((name, selected), (target, path_pair_id))
            kills.append((target, path_pair_id))
            entered.set()
            self.assertTrue(release.wait(10))
            return kill(backend, target, path_pair_id=path_pair_id, **kwargs)

        def model(pair):
            return controller._Controller__model.get_file(ModelFile.build_file_id(name, pair))

        def staged_bytes():
            return os.path.getsize(peer_stage) if os.path.isfile(peer_stage) else 0

        self._process_until(lambda: all(controller.scans.reconciled(pair) for pair in (selected, peer)),
                            "Both path pairs must reconcile before Queue")
        with ThreadPoolExecutor(max_workers=2) as http:
            def post(action, pair):
                query = urlencode({"file_id": ModelFile.build_file_id(name, pair), "path_pair_id": pair})
                return http.submit(app.post, f"/server/command/{action}/{name}?{query}", expect_errors=True)

            for pair in (selected, peer):
                queued = post("queue", pair)
                self._process_until(queued.done, "Authenticated folder Queue did not return")
                self.assertEqual(200, queued.result().status_int)
            self._process_until(lambda: all(model(pair).state == ModelFile.State.DOWNLOADING
                                            for pair in (selected, peer)) and 0 < staged_bytes() < size,
                                "Both folders must be downloading before selected Stop")
            registry = controller._Controller__pending_queues
            selected_id = ModelFile.build_file_id(name, selected)
            sequence = registry.sequence(selected_id)
            duplicate = post("queue", selected)
            self._process_until(duplicate.done, "Repeated authenticated folder Queue did not return")
            self.assertEqual(200, duplicate.result().status_int)
            self.assertEqual(sequence, registry.sequence(selected_id))
            with patch.object(Lftp, "kill", held_kill):
                stopped = post("stop", selected)
                try:
                    self._process_until(entered.is_set, "Native kill did not enter the selected hold")
                    repeated_stop = post("stop", selected)
                    self._process_until(lambda: any(
                        operation.file_id == selected_id and operation.stop is not None and
                        len(operation.stop.callbacks or ()) == 2
                        for operation in controller._Controller__lftp_owner.operations()
                    ), "Readmitted Stop did not join the exact first native operation")
                    self.assertFalse(repeated_stop.done())
                    before = staged_bytes()
                    self.assertLess(before, size)
                    self._process_until(lambda: staged_bytes() > before, "Disjoint peer did not write during held kill")
                    self.assertFalse(stopped.done())
                    self.assertFalse(model(peer).explicitly_stopped)
                finally:
                    release.set()
                self._process_until(lambda: stopped.done() and repeated_stop.done(),
                                    "Both selected Stops must return after native release")
            self.assertEqual(200, stopped.result().status_int)
            self.assertEqual(200, repeated_stop.result().status_int)
            self.assertEqual([(name, selected)], kills)
            self._process_until(lambda: model(selected).explicitly_stopped and
                                model(peer).state == ModelFile.State.DOWNLOADED,
                                "Selected Stop and disjoint Final did not settle")
        self.assertIn(ModelFile.build_file_id(name, selected), self.controller_persist.stopped_file_names)
        self.assertNotIn(ModelFile.build_file_id(name, peer), self.controller_persist.stopped_file_names)
        with open(peer_final, "rb") as payload:
            self.assertEqual(bytes([255]) * size, payload.read())

    def test_authenticated_folder_queues_are_admitted_before_held_native_prompt(self):
        self._exercise_authenticated_folder_queues_while_native_prompt_is_held()

    def test_authenticated_queue_refuses_a_clear_collision_receipt_from_another_pair(self):
        name, leaf, size = "scoped-collision-receipt", "payload.bin", 256 * 1024
        for root in (self.remote_movies, self.remote_tv):
            folder = Path(root, name)
            folder.mkdir()
            self._write_file(folder, leaf, size)
            self._allow_group_access(root)
        self._start_controller()
        controller = self.controller
        specs = [(pair, ModelFile.build_file_id(name, pair)) for pair in (self.movies_pair_id, self.tv_pair_id)]
        selected, peer = specs
        self._process_until(lambda: all(controller.scans.reconciled(pair) for pair, _ in specs),
                            "Both Queue scopes must have current source and local scans")
        app = self._authenticated_delete_app()
        preflight = controller._queue_collision_admission().preflight
        native_queue = Lftp.queue
        sends = []

        def cross_pair_receipt(file, command, intent, **kwargs):
            result = preflight(file, command, intent, **kwargs)
            if file.file_id == selected[1]:
                self.assertEqual("clear", result[0])
                return (*result[:3], result[3]._replace(verified_file_id=peer[1]))
            return result

        def observe_send(backend, target, is_dir, **kwargs):
            if target == name:
                sends.append(kwargs["remote_base_dir_path"])
            return native_queue(backend, target, is_dir, **kwargs)

        def queue(pair, file_id):
            query = urlencode({"file_id": file_id, "path_pair_id": pair})
            return app.post(f"/server/command/queue/{name}?{query}", expect_errors=True)

        with ThreadPoolExecutor(max_workers=2) as http, patch.object(Lftp, "queue", observe_send), \
                patch.object(QueueCollisionAdmission, "preflight", side_effect=cross_pair_receipt):
            denied = http.submit(queue, *selected)
            accepted = http.submit(queue, *peer)
            self._process_until(lambda: denied.done() and accepted.done(), "Authenticated Queue did not settle")
            self.assertEqual(409, denied.result().status_int)
            self.assertIn("Queue preflight is not safe", denied.result().text)
            self.assertEqual(200, accepted.result().status_int)
            final = Path(self.local_tv, name, leaf)
            self._process_until(final.is_file, "The independently proved peer did not reach Final")
            self.assertEqual(bytes([255]) * size, final.read_bytes())
        self.assertEqual([self.remote_tv], sends)
        self.assertFalse(Path(self.local_movies, name, leaf).exists())

    def test_expired_queue_keeps_its_held_native_dispatch_and_allows_the_peer(self):
        self._exercise_authenticated_folder_queues_while_native_prompt_is_held(retry=True)

    def _exercise_authenticated_folder_queues_while_native_prompt_is_held(self, *, retry=False):
        name, leaf = "held-queue-folder", "part.bin"
        targets = (
            (self.movies_pair_id, self.remote_movies, self.local_movies, 1024 * 1024),
            (self.tv_pair_id, self.remote_tv, self.local_tv, 1536 * 1024),
        )
        for _, remote, _, size in targets:
            folder = os.path.join(remote, name)
            os.mkdir(folder)
            self._write_file(folder, leaf, size)
            self._allow_group_access(remote)
        self.context.config.lftp.rate_limit = 512 * 1024
        self.context.config.lftp.num_max_connections_per_dir_file = 1
        self._start_controller()
        controller = self.controller
        self._process_until(lambda: all(controller.scans.reconciled(pair) for pair, *_ in targets),
                            "Both Queue scopes must have current source and local scans")
        app = self._authenticated_delete_app()
        entered, release = Event(), Event()
        native_queue = Lftp.queue
        dispatched = []

        def held_queue(backend, target, is_dir, **kwargs):
            if target == name:
                remote = kwargs["remote_base_dir_path"]
                dispatched.append(remote)
                self.assertTrue(is_dir)
                if remote == self.remote_movies:
                    entered.set()
                    self.assertTrue(release.wait(10))
            return native_queue(backend, target, is_dir, **kwargs)

        with ThreadPoolExecutor(max_workers=1) as http, patch.object(Lftp, "queue", held_queue):
            try:
                for pair, *_ in targets:
                    file_id = ModelFile.build_file_id(name, pair)
                    query = urlencode({"file_id": file_id, "path_pair_id": pair})
                    request = http.submit(app.post, f"/server/command/queue/{name}?{query}", expect_errors=True)
                    self._process_until(lambda: entered.is_set() and request.done(),
                                        "Authenticated folder Queue did not acknowledge during the held native call")
                    self.assertEqual(200, request.result().status_int)
                    dispatch = controller._pending_queue_attempts()[file_id]
                    self.assertEqual((1, pair), (dispatch.operation_sequence, dispatch.path_pair_id))
                    if retry and pair == self.movies_pair_id:
                        dispatch.accepted_at_monotonic -= controller._lftp_status.max_age_seconds + 1
                        duplicate = http.submit(app.post, f"/server/command/queue/{name}?{query}", expect_errors=True)
                        self._process_until(duplicate.done, "Expired Queue did not respond during its held native call")
                        self.assertEqual(200, duplicate.result().status_int)
                        self.assertIs(dispatch, controller._pending_queue_attempts()[file_id])
                self.assertEqual([self.remote_movies], dispatched)
            finally:
                release.set()

            for pair, _, local, size in targets:
                file_id = ModelFile.build_file_id(name, pair)
                self._process_until(lambda: controller._Controller__model.get_file(file_id).state ==
                                    ModelFile.State.DOWNLOADED, "Admitted folder did not settle to Final")
                with open(os.path.join(local, name, leaf), "rb") as payload:
                    self.assertEqual(bytes([255]) * size, payload.read())
        self.assertEqual([self.remote_movies, self.remote_tv], dispatched)

    def test_queue_and_delete_commands_use_matching_path_pair_roots(self):
        self._start_controller()
        self._wait_for_duplicate_roots()

        tv_file = self._get_model_file_by_pair(self.tv_pair_id)
        movies_file = self._get_model_file_by_pair(self.movies_pair_id)
        self.assertIsNotNone(tv_file)
        self.assertIsNotNone(movies_file)

        self.controller.queue_command(Controller.Command(Controller.Command.Action.QUEUE, tv_file.file_id))
        self._process_until(
            lambda: os.path.exists(os.path.join(self.local_tv, self.duplicate_name)),
            "Timed out waiting for tv duplicate to download",
        )
        self.assertEqual(2048, os.path.getsize(os.path.join(self.local_tv, self.duplicate_name)))
        self.assertFalse(os.path.exists(os.path.join(self.local_movies, self.duplicate_name)))

        self.controller.queue_command(Controller.Command(Controller.Command.Action.QUEUE, movies_file.file_id))
        self._process_until(
            lambda: os.path.exists(os.path.join(self.local_movies, self.duplicate_name)),
            "Timed out waiting for movies duplicate to download",
        )
        self.assertEqual(1024, os.path.getsize(os.path.join(self.local_movies, self.duplicate_name)))

        self._process_until(
            lambda: self._get_model_file_by_pair(self.tv_pair_id).state == ModelFile.State.DOWNLOADED,
            "Timed out waiting for tv download publication before Delete Local",
        )
        app = self._authenticated_delete_app()
        query = urlencode({"file_id": tv_file.file_id, "path_pair_id": self.tv_pair_id})
        with ThreadPoolExecutor(max_workers=1) as executor:
            for scope, selected, peer in (
                    ("local", self.local_tv, self.local_movies), ("remote", self.remote_tv, self.remote_movies)):
                pending = executor.submit(app.delete, f"/server/command/delete_{scope}/{self.duplicate_name}?{query}")
                self._process_until(
                    pending.done, f"Timed out waiting for the authenticated Delete {scope} response",
                )
                response = pending.result()
                self.assertEqual(200, response.status_int)
                self.assertEqual(f"Requested {scope} delete for file '{self.duplicate_name}'", response.text)
                self._process_until(
                    lambda: not os.path.exists(os.path.join(selected, self.duplicate_name)),
                    f"Timed out waiting for tv {scope} duplicate to delete",
                )
                with open(os.path.join(peer, self.duplicate_name), "rb") as peer_file:
                    self.assertEqual(bytes([255]) * 1024, peer_file.read())

    def _authenticated_delete_app(self):
        self.context.args.html_path = self.temp_dir
        store = ApiKeyStore(file_path=os.path.join(self.work_dir, "delete-api-keys.json"))
        key = store.create_api_key("delete-test", ["admin"])
        return WebTestApp(
            WebAppBuilder(self.context, self.controller, AutoQueuePersist(), store).build(),
            extra_environ={"HTTP_AUTHORIZATION": "Bearer " + key["secret"]},
        )

    def test_authenticated_summary_uses_native_settled_scan_authority(self):
        pair, name, size = self.tv_pair_id, "settled-scan-fixture.bin", 4096
        file_id = ModelFile.build_file_id(name, pair)
        spool = os.path.join(self.work_dir, "settled-scan-spool")
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=128, durable_enabled=True, durable_path=spool,
            policy={"default": "off", "rules": {"scan.authority": "info", "scan.pair_join": "info"}},
        )
        self.context.breadcrumb_trace = trace
        try:
            self._start_controller()
            self._process_until(lambda: all(self.controller.scans.reconciled(scope) for scope in (
                self.movies_pair_id, pair,
            )), "Both path pairs must have initial scan authority")
            app = self._authenticated_delete_app()
            environ = {"PATH_INFO": "/server/model/v1/summary/stream", **app.extra_environ}
            setup_testing_defaults(environ)
            response = []

            def start_response(status, headers, _exc_info=None):
                response.extend([status, dict(headers)])

            body = app.app(environ, start_response)
            events = iter(body)

            def next_summary():
                lines = next(events).decode().splitlines()
                self.assertIn("event: model-summary", lines)
                return json.loads(next(line[6:] for line in lines if line.startswith("data: ")))

            def scope(summary):
                return next(row for row in summary["path_pairs"] if row["path_pair_id"] == pair)

            try:
                initial = next_summary()
                self.assertEqual("200 OK", response[0])
                self.assertEqual(initial, app.get("/server/model/v1/summary").json)
                with patch.object(self.controller.events, "record",
                                  wraps=self.controller.events.record) as recorder:
                    self._write_file(self.remote_tv, name, size)
                    self.controller._Controller__remote_scan_process.force_scan(pair)

                    def settled():
                        summary = self.controller.get_model_summary()
                        return scope(summary)["remote_size"] == scope(initial)["remote_size"] + size and \
                            summary["scan_authority"]["publication_id"] > initial["scan_authority"]["publication_id"]

                    self._process_until(settled, "Targeted remote scan did not publish new scope and authority")
                    updated = next_summary()
                    self.assertEqual(updated, app.get("/server/model/v1/summary").json)
                    self.assertGreater(updated["model_version"], initial["model_version"])
                    self.assertEqual(scope(initial)["root_count"] + 1, scope(updated)["root_count"])
                    self.assertEqual(scope(initial)["remote_size"] + size, scope(updated)["remote_size"])
                    root = next(file for file in self.controller.get_model_files() if file.file_id == file_id)
                    self.assertEqual(size, root.remote_size)
                    authority = updated["scan_authority"]
                    emitted = next(call.kwargs for call in recorder.call_args_list
                                   if call.kwargs.get("message") == "scan_authority"
                                   and call.kwargs["details"]["publication_id"] == authority["publication_id"])
                self.assertEqual(authority, {key: emitted["details"][key] for key in authority})
                self.assertTrue(trace.wait_for_ingress(4.0), trace.durable_snapshot())
                self.assertTrue(trace.flush_durable(4.0), trace.durable_snapshot())
                with open(os.path.join(spool, "breadcrumbs.jsonl"), encoding="utf-8") as file:
                    records = [json.loads(line) for line in file if line.strip()]
                finalized = next(row for row in records if row.get("message") == "scan_authority"
                                 and row.get("corr_id") == emitted["corr_id"])
                retained = finalized["details"]
                expected_prefix = list(emitted["details"].items())[:len(retained)]
                self.assertEqual(expected_prefix, list(retained.items()))
                self.assertEqual(authority["outcome"], retained["outcome"])
                self.assertNotIn(name, json.dumps(finalized))
                pair_ref = opaque_trace_correlation("scan-pair|" + pair)
                root_ref = opaque_trace_correlation("scan-root|" + file_id)
                joined_pair = next(row["details"] for row in records if row.get("message") == "scan_pair_join"
                                   and row.get("corr_id") == pair_ref
                                   and row["details"]["publication_id"] == authority["publication_id"])
                self.assertEqual(authority["outcome"], joined_pair["outcome"])
                joined_roots = next(row["details"] for row in records
                                    if row.get("message") == "scan_root_membership_join"
                                    and row["details"]["publication_id"] == authority["publication_id"])
                self.assertEqual(authority["model_version"], joined_roots["model_version"])
                root_refs = joined_roots["root_correlations"]
                width = len(root_ref)
                position = [root_refs[index:index + width] for index in range(0, len(root_refs), width)].index(root_ref)
                pair_index = int(joined_roots["root_pair_indexes"][position], 16)
                self.assertEqual(pair_ref, joined_roots["pair_correlations"][pair_index * width:(pair_index + 1) * width])
                self.assertEqual("r", joined_roots["root_state_codes"][position * 6 + 4])
                self.assertNotIn(name, json.dumps(joined_roots))
            finally:
                body.close()
        finally:
            trace.close()

    def test_authenticated_same_name_queues_keep_finalized_traces_scoped(self):
        self._assert_authenticated_same_name_completion_traces("enabled")

    def test_authenticated_same_name_queues_complete_with_completion_trace_disabled(self):
        self._assert_authenticated_same_name_completion_traces("disabled")

    def test_authenticated_same_name_queues_complete_when_completion_trace_raises(self):
        self._assert_authenticated_same_name_completion_traces("raising")

    def test_authenticated_queues_complete_while_boundary_stat_is_held(self):
        self._assert_authenticated_same_name_completion_traces("enabled", hold_stat=True)

    def _assert_authenticated_same_name_completion_traces(self, mode, *, hold_stat=False):
        name = "trace-selected.bin"
        peers = (
            (self.movies_pair_id, self.remote_movies, self.local_movies, 200 * 1024),
            (self.tv_pair_id, self.remote_tv, self.local_tv, 240 * 1024),
        )
        for _, remote, _, size in peers:
            self._write_file(remote, name, size)
            self._allow_group_access(remote)
        spool = os.path.join(self.work_dir, "queue-spool")
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=128, durable_enabled=True, durable_path=spool,
            policy={"default": "off", "rules": {
                "controller": "info" if hold_stat else "off",
                "queue.readiness": "info", "queue.exclusion": "info",
                "completion.gate": "off" if mode == "disabled" else "info",
            }},
        )
        entered, release = Event(), Event()
        if hold_stat:
            from controller import stop_trace
            facts = stop_trace._facts

            def held(path, allocated=False):
                if allocated:
                    entered.set()
                    release.wait(15)
                return facts(path, allocated)

            self.enterContext(patch.object(stop_trace, "_facts", held))
        self.context.breadcrumb_trace = trace
        original_record = trace.record
        marker_attempts = set()

        def record(source, message, details, **envelope):
            if message == "downloaded_marker_added":
                marker_attempts.add(envelope["corr_id"])
                if mode == "raising":
                    raise RuntimeError("completion breadcrumb sink")
            return original_record(source, message, details, **envelope)

        self.enterContext(patch.object(trace, "record", side_effect=record))
        try:
            self._start_controller()
            self._process_until(lambda: all(self.controller.scans.reconciled(pair) for pair, *_ in peers),
                                "Both scoped pairs must complete initial reconciliation")
            app = self._authenticated_delete_app()

            def find(file_id):
                return next((file for file in self.controller.get_model_files() if file.file_id == file_id), None)

            selected = []
            with ThreadPoolExecutor(max_workers=1) as http:
                for pair, _, local, size in peers:
                    file_id = ModelFile.build_file_id(name, pair)
                    self._process_until(lambda: find(file_id) is not None, "Scoped remote file is missing")
                    query = urlencode({"file_id": file_id, "path_pair_id": pair})
                    command = http.submit(app.post, f"/server/command/queue/{name}?{query}")
                    self._process_until(command.done, "Authenticated Queue did not return")
                    self.assertEqual(200, command.result().status_int)
                    final_path = os.path.join(local, name)
                    self._process_until(lambda: os.path.isfile(final_path), "Scoped file did not reach Final")
                    with open(final_path, "rb") as file:
                        self.assertEqual(bytes([255]) * size, file.read())
                    self._process_until(lambda: find(file_id).state is ModelFile.State.DOWNLOADED,
                                        "Scoped file was not published as downloaded")
                    selected.append(file_id)
                    if hold_stat:
                        self.assertTrue(entered.wait(1))
                        self.assertTrue(self.controller._stop_samples.worker.is_alive())
            if hold_stat:
                release.set()
                self.controller._stop_samples.worker.join(2)
            self.controller.exit()
            self.controller = None
            self.assertTrue(trace.wait_for_ingress(4.0), trace.durable_snapshot())
            self.assertTrue(trace.flush_durable(4.0), trace.durable_snapshot())
            with open(os.path.join(spool, "breadcrumbs.jsonl"), encoding="utf-8") as file:
                rows = [json.loads(line) for line in file if line.strip()]
            if hold_stat:
                samples = {row["file_id"]: row["details"]["disk_sample"] for row in rows
                           if row.get("message") == "stop_resume_boundary"}
                self.assertEqual({selected[0]: "async", selected[1]: "busy"}, samples)
            observed = set()
            for file_id in selected:
                correlation = f"fractional-mtime:{opaque_trace_correlation(file_id)}"
                flow = f"fractional-queue:{opaque_trace_correlation(f'queue:{file_id}:1')}"
                target = [row for row in rows if row.get("corr_id") == correlation]
                by_event = {row["message"]: row for row in target}
                self.assertTrue({"queue_admission", "queue_dispatch", "queue_callback", "queue_http_wait"} <= by_event.keys())
                for event in ("queue_dispatch", "queue_callback", "queue_http_wait"):
                    self.assertEqual(flow, by_event[event]["flow_id"])
                self.assertEqual("submitted", by_event["queue_dispatch"]["details"]["result"])
                self.assertEqual("success", by_event["queue_http_wait"]["details"]["outcome"])
                self.assertTrue(all(row["file_id"] is None and row["path_pair_id"] is None for row in target))
                self.assertNotIn(name, json.dumps(target))
                completion_ref = f"completion:{opaque_trace_correlation(file_id)}"
                markers = [row for row in rows if row.get("corr_id") == completion_ref
                           and row.get("message") == "downloaded_marker_added"]
                if mode == "enabled":
                    self.assertEqual(1, len(markers))
                    marker = markers[0]
                    self.assertEqual("completion.gate", marker["category"])
                    self.assertEqual("completion_gate", marker["stage"])
                    self.assertEqual({"schema", "root", "marker_mutation", "captured_monotonic_ns"},
                                     marker["details"].keys())
                    self.assertEqual("completion_scan_join.v1", marker["details"]["schema"])
                    self.assertEqual("inserted", marker["details"]["marker_mutation"])
                    self.assertIs(marker["details"]["root"], True)
                    self.assertIsNone(marker["file_id"])
                    self.assertNotIn(name, json.dumps(marker))
                else:
                    self.assertEqual([], markers)
                observed.add(flow)
            self.assertEqual(2, len(observed))
            self.assertEqual(set() if mode == "disabled" else {
                f"completion:{opaque_trace_correlation(file_id)}" for file_id in selected
            }, marker_attempts)
        finally:
            release.set()
            trace.close()

    def test_authenticated_compact_summary_stream_and_read_follow_normal_queue(self):
        root, size = "summary-file.bin", 1024 * 1024
        self._write_file(self.remote_tv, root, size)
        self._allow_group_access(self.remote_tv)
        self.context.config.lftp.rate_limit = 384 * 1024
        self._start_controller()
        self._process_until(lambda: all(self.controller.scans.reconciled(pair) for pair in (
            self.movies_pair_id, self.tv_pair_id,
        )), "Both local and remote pairs must reconcile before the Queue")
        app = self._authenticated_delete_app()

        def tv_row(summary):
            return next(row for row in summary["path_pairs"] if row["path_pair_id"] == self.tv_pair_id)

        def frame():
            lines = next(events).decode().splitlines()
            self.assertIn("event: model-summary", lines)
            return json.loads(next(line[6:] for line in lines if line.startswith("data: ")))

        environ = {"PATH_INFO": "/server/model/v1/summary/stream", **app.extra_environ}
        setup_testing_defaults(environ)
        response = []

        def start_response(status, headers, _exc_info=None):
            response.extend([status, dict(headers)])

        body = app.app(environ, start_response)
        events = iter(body)
        try:
            initial = frame()
            self.assertEqual("200 OK", response[0])
            self.assertIn("text/event-stream", response[1]["Content-Type"])
            self.assertEqual(app.get("/server/model/v1/summary").json, initial)
            self.assertEqual(0, tv_row(initial)["active_count"])
            self.assertEqual(0, tv_row(initial)["transferred_size"])
            file_id = ModelFile.build_file_id(root, self.tv_pair_id)
            query = urlencode({"file_id": file_id, "path_pair_id": self.tv_pair_id})
            with ThreadPoolExecutor(max_workers=1) as http:
                queued = http.submit(app.post, f"/server/command/queue/{root}?{query}")
                self._process_until(queued.done, "Authenticated Queue did not return")
                self.assertEqual(200, queued.result().status_int)

            def progress_published():
                row = tv_row(self.controller.get_model_summary())
                return row["active_count"] == 1 and 0 < row["transferred_size"] < size

            self._process_until(progress_published, "No positive compact summary progress during the Queue")
            active = frame()
            self.assertGreater(active["model_version"], initial["model_version"])
            self.assertEqual(1, tv_row(active)["active_count"])
            self.assertTrue(0 < tv_row(active)["transferred_size"] < size)
            current = app.get("/server/model/v1/summary").json
            self.assertEqual(active["model_version"], current["model_version"])
            self.assertEqual(tv_row(active), tv_row(current))
            selected, = (file for file in self.controller.get_model_files() if file.file_id == file_id)
            self.assertEqual(ModelFile.State.DOWNLOADING, selected.state)
            self.assertEqual(selected.transferred_size, tv_row(active)["transferred_size"])

            final = os.path.join(self.local_tv, root)
            self._process_until(lambda: os.path.isfile(final) and tv_row(self.controller.get_model_summary())[
                "completed_count"
            ] == 1, "The selected file never reached compact Final summary")
            with open(final, "rb") as file:
                self.assertEqual(bytes([255]) * size, file.read())
            complete = frame()
            self.assertGreater(complete["model_version"], active["model_version"])
            self.assertEqual(0, tv_row(complete)["active_count"])
            self.assertEqual(size, tv_row(complete)["transferred_size"])
            self.assertEqual(1, tv_row(complete)["completed_count"])
            self.assertNotIn(root, json.dumps(complete))
        finally:
            body.close()

    def test_authenticated_stop_supersedes_held_extract_start(self):
        self._assert_authenticated_stop_supersedes_held_auxiliary_start("extract")

    def test_authenticated_stop_supersedes_held_validate_start(self):
        self._assert_authenticated_stop_supersedes_held_auxiliary_start("validate")

    def _assert_authenticated_stop_supersedes_held_auxiliary_start(self, action):
        name, leaf, peer_size = "selected.zip", "part.bin", 1024 * 1024
        with ZipFile(os.path.join(self.remote_movies, name), "w") as archive:
            archive.writestr(leaf, b"native archive payload")
        remote_peer = os.path.join(self.remote_tv, name)
        os.mkdir(remote_peer)
        self._write_file(remote_peer, leaf, peer_size)
        self._allow_group_access(self.remote_movies)
        self._allow_group_access(self.remote_tv)
        self.context.config.lftp.rate_limit = 512 * 1024
        self.context.config.lftp.num_max_connections_per_dir_file = 1
        self._start_controller()
        controller = self.controller
        app = self._authenticated_delete_app()
        selected, peer = self.movies_pair_id, self.tv_pair_id
        selected_id = ModelFile.build_file_id(name, selected)
        process = controller.extract_process if action == "extract" else controller.validate_process
        start, release = Event(), Event()
        native_start = type(process).start

        def held_start(worker):
            if worker is process:
                start.set()
                assert release.wait(10)
            native_start(worker)

        def downloaded(pair):
            file_id = ModelFile.build_file_id(name, pair)
            return any(file.file_id == file_id and file.state == ModelFile.State.DOWNLOADED
                       for file in controller.get_model_files())

        self._process_until(lambda: all(controller.scans.reconciled(pair) for pair in (selected, peer)),
                            "Both path pairs must reconcile before Queue")
        with ThreadPoolExecutor(max_workers=2) as http:
            def post(command, pair):
                query = urlencode({"file_id": ModelFile.build_file_id(name, pair), "path_pair_id": pair})
                return http.submit(app.post, f"/server/command/{command}/{name}?{query}", expect_errors=True)

            def response(request):
                self._process_until(request.done, "Authenticated command did not return")
                return request.result()

            self.assertEqual(200, response(post("queue", selected)).status_int)
            self._process_until(lambda: downloaded(selected), "The selected archive did not reach Final")
            with patch.object(type(process), "start", held_start), patch.object(type(process), action) as send:
                waiting = post(action, selected)
                try:
                    self._process_until(start.is_set, "The selected auxiliary start did not enter the native hold")
                    peer_queue = response(post("queue", peer))
                    self.assertEqual(200, peer_queue.status_int)
                    self.assertFalse(waiting.done())
                    self.assertIn(selected_id, controller._pair_work.dispatching)
                    stopped = response(post("stop", selected))
                    self.assertEqual(409, stopped.status_int)
                    self.assertIn("not Queued or Downloading", stopped.text)
                    rejected = response(waiting)
                    self.assertEqual(503, rejected.status_int)
                    self.assertEqual(f"{action.capitalize()} worker unavailable", rejected.text)
                    self.assertNotIn(selected_id, controller._pair_work.dispatching)
                    self._process_until(lambda: downloaded(peer), "Disjoint peer did not reach Final during held start")
                    self.assertIsNone(process.pid)
                finally:
                    release.set()
                self._process_until(lambda: process.pid is not None, "The released native worker did not start")
                send.assert_not_called()
        with open(os.path.join(self.local_tv, name, leaf), "rb") as payload:
            self.assertEqual(bytes([255]) * peer_size, payload.read())

    def test_authenticated_extract_and_held_validate_allow_peer_folder_queue(self):
        archive_name, leaf_name, peer_name = "bundle.zip", "contents.txt", "peer-folder"
        payload = b"native archive payload"
        with ZipFile(os.path.join(self.remote_movies, archive_name), "w") as archive:
            archive.writestr(leaf_name, payload)
        remote_peer = os.path.join(self.remote_tv, peer_name)
        os.mkdir(remote_peer)
        self._write_file(remote_peer, "part.bin", 256 * 1024)
        self._allow_group_access(self.remote_movies)
        self._allow_group_access(self.remote_tv)
        self._start_controller()
        app = self._authenticated_delete_app()

        def find(name, pair):
            return next((file for file in self.controller.get_model_files()
                         if file.name == name and file.path_pair_id == pair), None)

        def submit(action, file):
            query = urlencode({"file_id": file.file_id, "path_pair_id": file.path_pair_id})
            return http.submit(app.post, f"/server/command/{action}/{file.name}?{query}", expect_errors=True)

        def response(receipt):
            self._process_until(receipt.done, "Authenticated command did not return")
            return receipt.result()

        self._process_until(lambda: find(archive_name, self.movies_pair_id) and find(peer_name, self.tv_pair_id),
                            "Archive and peer folder were not scanned")
        selected = find(archive_name, self.movies_pair_id)
        peer = find(peer_name, self.tv_pair_id)
        with ThreadPoolExecutor(max_workers=2) as http:
            final = Path(self.local_movies, archive_name)
            with patch("controller.stage_publication.source_has_artifact", return_value=True) as blocked:
                self.assertEqual(200, response(submit("queue", selected)).status_int)
                self._process_until(lambda: blocked.called and find(archive_name, self.movies_pair_id).final_move_pending,
                                    "Archive did not wait for the staging check")
                self.assertFalse(final.exists())
                for action in ("extract", "validate"):
                    self.assertEqual(409, response(submit(action, selected)).status_int)
            self._process_until(lambda: final.is_file() and not find(archive_name, self.movies_pair_id).final_move_pending,
                                "Archive did not reach Final")
            self.assertEqual(Path(self.remote_movies, archive_name).read_bytes(), final.read_bytes())
            # A second render can run before Local replaces the pre-move scan.
            with patch.object(self.controller._Controller__local_scan_process, "pop_results", return_value=[]):
                self.controller._Controller__model_builder.request_rebuild()
                self.controller.process()
                self.assertFalse(find(archive_name, self.movies_pair_id).final_move_pending)
            extract = response(submit("extract", selected))
            self.assertEqual(200, extract.status_int)
            self.assertEqual(f"Requested extraction for file '{archive_name}'", extract.text)
            extracted = os.path.join(self.local_movies, "bundle", leaf_name)
            self._process_until(lambda: os.path.isfile(extracted) and os.path.getsize(extracted) == len(payload),
                                "Native Extract did not write the scoped output")
            with open(extracted, "rb") as file:
                self.assertEqual(payload, file.read())
            self._process_until(lambda: find(archive_name, self.movies_pair_id).state == ModelFile.State.EXTRACTED,
                                "Extract did not settle on the scoped model row")

            process = self.controller.validate_process
            start, release = Event(), Event()
            native_start = type(process).start

            def hold_start(worker):
                if worker is process:
                    start.set()
                    assert release.wait(7)
                native_start(worker)

            with patch.object(type(process), "start", hold_start):
                validate = submit("validate", selected)
                try:
                    self._process_until(start.is_set, "Native Validate startup was not held")
                    self.assertIsNone(process.pid)
                    self.assertFalse(validate.done())
                    self.assertEqual(200, response(submit("queue", peer)).status_int)
                    self._process_until(lambda: find(peer_name, self.tv_pair_id).state == ModelFile.State.DOWNLOADED,
                                        "Disjoint folder did not reach Final during held Validate startup")
                    with open(os.path.join(self.local_tv, peer_name, "part.bin"), "rb") as file:
                        self.assertEqual(bytes([255]) * (256 * 1024), file.read())
                    self.assertFalse(validate.done())
                finally:
                    release.set()
                validated = response(validate)
            self.assertEqual(200, validated.status_int)
            self.assertEqual(f"Requested validation for file '{archive_name}'", validated.text)
            self._process_until(lambda: find(archive_name, self.movies_pair_id).state == ModelFile.State.VALIDATED,
                                "Native Validate did not publish a result for the selected archive")

    def test_refresh_path_pairs_picks_up_newly_enabled_pair_without_restart(self):
        self.context.path_pair_manager.update_pair(
            PathPair(
                id=self.tv_pair_id,
                name="TV",
                remote_path=self.remote_tv,
                local_path=self.local_tv,
                enabled=False,
                auto_queue=False,
            )
        )

        self._start_controller()
        self._process_until(
            lambda: len([
                file for file in self.controller.get_model_files()
                if file.name == self.duplicate_name
            ]) == 1,
            "Timed out waiting for single enabled path pair to scan",
        )
        self.assertIsNone(self._get_model_file_by_pair(self.tv_pair_id))

        self.context.path_pair_manager.update_pair(
            PathPair(
                id=self.tv_pair_id,
                name="TV",
                remote_path=self.remote_tv,
                local_path=self.local_tv,
                enabled=True,
                auto_queue=False,
            )
        )

        self.controller.path_refresh.refresh()
        self._wait_for_duplicate_roots()

        self.assertIsNotNone(self._get_model_file_by_pair(self.movies_pair_id))
        self.assertIsNotNone(self._get_model_file_by_pair(self.tv_pair_id))

    def test_failed_path_pair_update_restores_running_scanners_and_keeps_peer_transfer(self):
        name, size = "refresh-peer", 3 * 1024 * 1024
        remote = os.path.join(self.remote_tv, name)
        os.mkdir(remote)
        self._write_file(remote, "part.bin", size)
        self._allow_group_access(self.remote_tv)
        self.context.config.lftp.rate_limit = 512 * 1024
        self.context.config.lftp.num_max_connections_per_dir_file = 1
        self._start_controller()
        controller = self.controller
        self._process_until(lambda: all(controller.scans.reconciled(pair) for pair in (
            self.movies_pair_id, self.tv_pair_id,
        )), "Both pairs must reconcile before the peer is queued")

        app = self._authenticated_delete_app()
        file_id = ModelFile.build_file_id(name, self.tv_pair_id)
        stage = os.path.join(controller._placement_paths.stage(self.tv_pair_id), name, "part.bin")
        final = os.path.join(self.local_tv, name, "part.bin")

        def staged_bytes():
            return os.path.getsize(stage) if os.path.isfile(stage) else 0

        def scanners():
            return tuple(getattr(controller, f"_Controller__{role}_scan_process")
                         for role in ("active", "local", "remote"))

        original = scanners()
        rejected = ()
        restored = False
        native_start = ScannerProcess.start
        existing = self.context.path_pair_manager.get_pair_by_id(self.movies_pair_id)

        def fail_replacement_local_start(process):
            nonlocal rejected
            replacement = scanners()
            if process is replacement[1] and existing.id not in controller._Controller__path_pairs_by_id:
                rejected = replacement
                assert rejected[0].pid is not None and rejected[0].is_alive()
                raise RuntimeError("fixture rejected the replacement local scanner")
            return native_start(process)

        def response_after_restore():
            nonlocal restored
            if rejected and not restored:
                self.assertEqual(original, scanners())
                self.assertTrue(all(process.is_alive() for process in original))
                self.assertIsNone(rejected[1].pid)
                self.assertIsNone(rejected[2].pid)
                restored = True
            return update.done()

        with ThreadPoolExecutor(max_workers=1) as http:
            query = urlencode({"file_id": file_id, "path_pair_id": self.tv_pair_id})
            queue = http.submit(app.post, f"/server/command/queue/{name}?{query}")
            self._process_until(queue.done, "Authenticated folder Queue did not return")
            self.assertEqual(200, queue.result().status_int)
            self._process_until(lambda: 0 < staged_bytes() < size, "Peer did not start writing to Stage")
            stage_before = staged_bytes()
            with patch.object(ScannerProcess, "start", fail_replacement_local_start):
                update = http.submit(app.put_json, f"/server/path-pairs/{existing.id}", {"enabled": False},
                                     expect_errors=True)
                self._process_until(response_after_restore, "Authenticated update did not compensate")
            response = update.result()
            self.assertEqual(500, response.status_int)
            self.assertFalse(response.json["success"])
            self.assertTrue(restored)
            self.assertFalse(rejected[0].is_alive())
            self.assertEqual(existing, self.context.path_pair_manager.get_pair_by_id(existing.id))
            self.assertTrue(all(process.is_alive() for process in scanners()))
            self.assertEqual(2, controller._path_pair_refresh.completed)
            self._process_until(lambda: staged_bytes() > stage_before or os.path.isfile(final),
                                "The unchanged peer stopped writing after refresh failed")
            self._process_until(lambda: controller._Controller__model.get_file(file_id).state ==
                                ModelFile.State.DOWNLOADED, "Peer did not publish Downloaded")
        self.assertFalse(os.path.exists(stage))
        with open(final, "rb") as file:
            self.assertEqual(bytes([255]) * size, file.read())

    def test_committed_refresh_does_not_wait_for_retired_scanner_before_peer_queue(self):
        self._exercise_refresh_during_old_join(followup=False)

    def test_followup_refresh_waits_without_fencing_peer_final_placement(self):
        self._exercise_refresh_during_old_join(followup=True)

    def _exercise_refresh_during_old_join(self, *, followup):
        names = ("existing-peer", "queued-peer")
        for name, size in zip(names, (4 * 1024 * 1024, 256 * 1024)):
            remote = os.path.join(self.remote_tv, name)
            os.mkdir(remote)
            self._write_file(remote, "part.bin", size)
        self._allow_group_access(self.remote_tv)
        self.context.config.lftp.rate_limit = 512 * 1024
        self.context.config.lftp.num_max_connections_per_dir_file = 1
        self.context.config.lftp.num_max_parallel_downloads = 2
        self._start_controller()
        controller = self.controller
        self._process_until(lambda: all(controller.scans.reconciled(pair) for pair in (
            self.movies_pair_id, self.tv_pair_id,
        )), "Both pairs must reconcile before the peer is queued")
        app = self._authenticated_delete_app()

        def queue_folder(name):
            file_id = ModelFile.build_file_id(name, self.tv_pair_id)
            query = urlencode({"file_id": file_id, "path_pair_id": self.tv_pair_id})
            return app.post(f"/server/command/queue/{name}?{query}", expect_errors=True)

        def current_scanners():
            return tuple(getattr(controller, f"_Controller__{role}_scan_process")
                         for role in ("active", "local", "remote"))

        running = ModelFile.build_file_id(names[0], self.tv_pair_id)
        stage = os.path.join(controller._placement_paths.stage(self.tv_pair_id), names[0], "part.bin")
        def running_bytes():
            frame = controller.get_model_root_updates(self.tv_pair_id, [running])
            return frame["records"][0]["transferred_size"]

        def stage_bytes():
            return os.path.getsize(stage) if os.path.isfile(stage) else 0

        previous = current_scanners()
        retired_local = previous[1]
        native_join = ScannerProcess.join
        entered, release, stop, progressed, followup_request = (Event() for _ in range(5))
        wait_started = []
        native_refresh = controller.path_refresh.refresh
        refresh_requests = 0

        def observe_refresh(*args, **kwargs):
            nonlocal refresh_requests
            refresh_requests += 1
            if refresh_requests == 2:
                followup_request.set()
            return native_refresh(*args, **kwargs)

        def held_join(process, timeout=None):
            if process is retired_local:
                wait_started.append(time.monotonic())
                entered.set()
                assert release.wait(12), "Retirement barrier expired"
            return native_join(process, timeout)

        def pump():
            while not stop.is_set():
                controller.process()
                if entered.is_set() and (running_bytes() or 0) > bytes_before:
                    progressed.set()
                stop.wait(0.02)

        with ThreadPoolExecutor(max_workers=2) as http, ThreadPoolExecutor(max_workers=1) as turns:
            initial_queue = http.submit(queue_folder, names[0])
            self._process_until(initial_queue.done, "Initial authenticated peer Queue did not return")
            self.assertEqual(200, initial_queue.result().status_int)
            self._process_until(lambda: stage_bytes() > 0 and (running_bytes() or 0) > 0,
                                "Existing peer must publish actual Stage progress")
            bytes_before, stage_before = running_bytes(), stage_bytes()
            with patch.object(ScannerProcess, "join", held_join), \
                    patch.object(controller.path_refresh, "refresh", observe_refresh):
                refresh = http.submit(app.put_json, f"/server/path-pairs/{self.movies_pair_id}", {"enabled": False})
                ticker = turns.submit(pump)
                second = None
                try:
                    self.assertTrue(entered.wait(4), "Refresh did not reach retirement of the exact old scanner")
                    replacement = current_scanners()
                    self.assertTrue(all(old is not new and new.is_alive() for old, new in zip(previous, replacement)))
                    self.assertNotIn(self.movies_pair_id, controller._Controller__path_pairs_by_id)
                    if followup:
                        self.assertEqual(200, refresh.result(timeout=2).status_int)
                        second = http.submit(app.put_json, f"/server/path-pairs/{self.movies_pair_id}", {"enabled": True})
                        self.assertTrue(followup_request.wait(2), "Follow-up did not reach refresh after saving")
                        self.assertTrue(self.context.path_pair_manager.get_pair_by_id(self.movies_pair_id).enabled)
                        deadline = time.monotonic() + 2
                        while not (controller._path_pair_refresh.requested or
                                   controller._path_pair_refresh.deferred is not None):
                            self.assertLess(time.monotonic(), deadline, "Follow-up refresh was never recorded")
                            time.sleep(0.01)
                    queue = http.submit(queue_folder, names[1])
                    try:
                        self.assertEqual(200, queue.result(timeout=2.5).status_int)
                    except TimeoutError:
                        print(f"retired scanner held: elapsed_ms={(time.monotonic()-wait_started[0])*1000:.1f} "
                              f"queue_done={queue.done()} refresh_done={refresh.done()} "
                              f"stage_before={stage_before} stage_now={stage_bytes()} "
                              f"bytes_before={bytes_before} bytes_now={running_bytes()}", flush=True)
                        self.fail("Retired scanner join still blocks independent authenticated Queue")
                    self.assertEqual(200, refresh.result(timeout=1).status_int)
                    self.assertTrue(progressed.wait(1), "Existing peer did not publish newer bytes during old join")
                    self.assertGreater(stage_bytes(), stage_before)
                    if second is not None:
                        peer_final = os.path.join(self.local_tv, names[1], "part.bin")
                        deadline = time.monotonic() + 2.5
                        while not os.path.isfile(peer_final) and time.monotonic() < deadline:
                            time.sleep(0.02)
                        print(f"follow-up refresh before drain release: "
                              f"generation={controller._path_pair_refresh.generation} "
                              f"requested={controller._path_pair_refresh.requested} "
                              f"queue_status={queue.result().status_int} final={os.path.isfile(peer_final)} "
                              f"followup_done={second.done()}", flush=True)
                        self.assertFalse(second.done())
                        self.assertTrue(os.path.isfile(peer_final), "Follow-up refresh fenced disjoint Final placement")
                        self.assertEqual(1, controller._path_pair_refresh.generation)
                        self.assertFalse(controller._path_pair_refresh.requested)
                    self.assertFalse(release.is_set())
                    print(f"retired scanner held: elapsed_ms={(time.monotonic()-wait_started[0])*1000:.1f} "
                          f"queue_done={queue.done()} refresh_done={refresh.done()} "
                          f"stage_before={stage_before} stage_now={stage_bytes()} "
                          f"bytes_before={bytes_before} bytes_now={running_bytes()}", flush=True)
                finally:
                    release.set()
                    stop.set()
                    ticker.result(timeout=6)
                    if second is not None:
                        self._process_until(second.done, "Follow-up refresh did not run after the old scanner drained")
            if second is not None:
                self.assertEqual(200, second.result().status_int)
                self.assertIn(self.movies_pair_id, controller._Controller__path_pairs_by_id)
                self.assertEqual(2, controller._path_pair_refresh.completed)
            self.assertEqual(1, len(wait_started))
            for name in names:
                final = os.path.join(self.local_tv, name, "part.bin")
                file_id = ModelFile.build_file_id(name, self.tv_pair_id)
                self._process_until(lambda: controller._Controller__model.get_file(file_id).state ==
                                    ModelFile.State.DOWNLOADED, "Peer did not publish verified Downloaded")
                with open(final, "rb") as downloaded, open(os.path.join(self.remote_tv, name, "part.bin"), "rb") as source:
                    self.assertEqual(source.read(), downloaded.read())

    def test_new_controller_after_exit_can_lazily_retire_its_own_scanners(self):
        self._start_controller()
        stopped_controller = self.controller
        stopped_controller.path_refresh.refresh()
        self._process_until(lambda: stopped_controller._path_pair_refresh.completed == 1,
                            "Initial runtime refresh did not complete")
        previous_owner = stopped_controller.path_runtime.retirement
        stopped_local = stopped_controller._Controller__local_scan_process
        stopped_controller.exit()
        self.controller = None
        self.assertFalse(previous_owner.available())
        with self.assertRaisesRegex(RuntimeError, "Scanner coordinator has already been started"):
            stopped_local.start()

        self._start_controller()
        self.assertFalse(self.controller.path_runtime.retirement is not None)
        self.controller.path_refresh.refresh()
        self._process_until(lambda: self.controller._path_pair_refresh.completed == 1,
                            "New runtime refresh did not complete")
        self.assertIsNot(previous_owner, self.controller.path_runtime.retirement)
        self.assertTrue(self.controller._Controller__local_scan_process.is_alive())


if __name__ == "__main__":
    unittest.main()
