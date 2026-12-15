# Copyright 2026, SeedSync Contributors, All rights reserved.

import logging
import os
import shutil
import stat
import sys
import tempfile
import unittest
import shlex
import time
from queue import Empty
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from threading import Event
from urllib.parse import quote, urlencode
from unittest.mock import MagicMock, PropertyMock, patch

import pytest
from webtest import TestApp as WebTestApp

from common import Args, Config, Context, Status, overrides
from common.path_pair import PathPair, PathPairManager
from controller import AutoQueuePersist, Controller, ControllerJob, ControllerPersist
from controller.controller import ControllerError, DownloadStartLifecycleEntry, _LftpOperation
from lftp import Lftp, LftpJobStatus
from model import ModelFile
from tests.utils import TestUtils, requires_live_ssh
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
        self._process_until(lambda: all(owner.is_path_pair_reconciled(pair) for pair, *_ in targets),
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
                self.assertIn(selected, owner._Controller__pending_queue_dispatches)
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
                self.assertNotIn(selected, owner._Controller__pending_queue_dispatches)
                self.assertNotIn((name, self.tv_pair_id, "TV"), owner._Controller__pending_completion_file_names)
            finally:
                release_first_queue.set()
                final_ready.set()
                release_empty.set()

    def test_expired_queue_keeps_its_held_native_dispatch_and_allows_the_peer(self):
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
        self._process_until(lambda: all(controller.is_path_pair_reconciled(pair) for pair, *_ in targets),
                            "Both Queue scopes must have current source and local scans")
        self.context.args.html_path = self.temp_dir
        store = ApiKeyStore(file_path=os.path.join(self.work_dir, "held-queue-api-keys.json"))
        key = store.create_api_key("held-queue", ["admin"])
        app = WebTestApp(WebAppBuilder(self.context, controller, AutoQueuePersist(), store).build(),
                         extra_environ={"HTTP_AUTHORIZATION": "Bearer " + key["secret"]})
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
                    dispatch = controller._Controller__pending_queue_dispatches[file_id]
                    self.assertEqual((1, pair), (dispatch.operation_sequence, dispatch.path_pair_id))
                    if pair == self.movies_pair_id:
                        dispatch.accepted_at_monotonic -= controller._Controller__lftp_status_cache_max_age_seconds + 1
                        duplicate = http.submit(app.post, f"/server/command/queue/{name}?{query}", expect_errors=True)
                        self._process_until(duplicate.done, "Expired Queue did not respond during its held native call")
                        self.assertEqual(200, duplicate.result().status_int)
                        self.assertIs(dispatch, controller._Controller__pending_queue_dispatches[file_id])
                self.assertEqual([self.remote_movies], dispatched)
            finally:
                release.set()

            for pair, _, local, size in targets:
                file_id = ModelFile.build_file_id(name, pair)
                self._process_until(lambda: controller._Controller__model.published_file(file_id).state ==
                                    ModelFile.State.DOWNLOADED, "Admitted folder did not settle to Final")
                with open(os.path.join(local, name, leaf), "rb") as payload:
                    self.assertEqual(bytes([255]) * size, payload.read())
        self.assertEqual([self.remote_movies, self.remote_tv], dispatched)

    def test_relocation_refusal_releases_the_deferred_queue_carrier(self):
        name, leaf = "relocation-collision", "retained.bin"
        pair, peer = self.movies_pair_id, self.tv_pair_id
        file_id, peer_id = (ModelFile.build_file_id(name, key) for key in (pair, peer))
        peer_size = 2 * 1024 * 1024
        self.context.config.lftp.rate_limit = 512 * 1024
        self.context.config.lftp.num_max_connections_per_dir_file = 1
        self._start_controller()
        controller = self.controller
        stage = Path(controller._Controller__get_staging_path(pair), name, leaf)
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
        self._process_until(lambda: all(controller.is_path_pair_reconciled(key) for key in (pair, peer))
                            and builder.has_unresolved_staging_collision(file_id),
                            "Local and Remote scanners did not establish the selected Collision")
        self.context.args.html_path = self.temp_dir
        store = ApiKeyStore(file_path=os.path.join(self.work_dir, "relocation-keys.json"))
        key = store.create_api_key("relocation", ["admin"])
        app = WebTestApp(WebAppBuilder(self.context, controller, AutoQueuePersist(), store).build(),
                         extra_environ={"HTTP_AUTHORIZATION": "Bearer " + key["secret"]})
        entered, release = Event(), Event()
        compare = Controller._Controller__compare_collision_leaf_job
        queue = Lftp.queue
        native_roots = []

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
        peer_stage = Path(controller._Controller__get_staging_path(peer), name, peer_source.name)
        reserved = False
        with ThreadPoolExecutor(max_workers=2) as http, patch.object(
                Controller, "_Controller__compare_collision_leaf_job", side_effect=held_comparison,
        ), patch.object(Lftp, "queue", observe_queue):
            selected = http.submit(post, pair, file_id)
            try:
                self._process_until(entered.is_set, "The selected Queue did not reach actual collision comparison")
                intents = controller._Controller__deferred_queue_intents_map()
                self.assertEqual("collision", intents[file_id].phase)
                self.assertFalse(selected.done())
                controller.reserve_path_pair_relocation(existing, updated)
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
                self.assertNotIn(file_id, intents, "The already-refused Queue is still eligible for retry")
                self.assertEqual(content, stage.read_bytes())
            finally:
                release.set()
                if reserved:
                    controller.release_path_pair_relocation(pair)
            retry = http.submit(post, pair, file_id)
            self._process_until(retry.done, "A fresh Queue did not settle after the relocation reservation was released")
            self.assertEqual(200, retry.result().status_int)
            remaining = final.with_name("remaining.bin")
            other_final = Path(self.local_tv, name, peer_source.name)
            self._process_until(lambda: remaining.is_file() and other_final.is_file(), "The selected and peer transfers did not reach Final")
            self.assertEqual(content, final.read_bytes())
            self.assertEqual(bytes([255]) * 4096, remaining.read_bytes())
            self.assertEqual(bytes([255]) * peer_size, other_final.read_bytes())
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
            lambda: self.controller.is_path_pair_reconciled(self.movies_pair_id)
            and self.controller.is_path_pair_reconciled(self.tv_pair_id),
            "Both pairs must have authoritative scans before dispatch",
        )
        selected = self._get_model_file_by_pair(self.movies_pair_id)
        stage = self.controller._Controller__get_staging_path(self.movies_pair_id)
        self.assertIsNotNone(stage)
        self._write_file(stage, delete_name, 16)
        delete = Controller.Command(Controller.Command.Action.DELETE_LOCAL, selected.file_id)
        callback = MagicMock()
        delete.add_callback(callback)
        self.controller.queue_command(delete)
        self.controller.process()
        wrapper, = self.controller._Controller__active_command_processes
        wrapper.process.join(timeout=5)
        self.assertEqual(0, wrapper.process.exitcode)
        self.assertFalse(os.path.exists(os.path.join(stage, delete_name)))
        self.assertFalse(os.path.exists(os.path.join(self.local_movies, delete_name)))
        result = wrapper.delete_local_result_queue
        self.assertIsNotNone(result)

        class HeldResult:
            released = False
            attempts = 0

            def get(self, block=True, timeout=None):
                self.attempts += 1
                if self.released:
                    return result.get(block=block, timeout=timeout)
                if block:
                    time.sleep(timeout)
                raise Empty

            def close(self):
                result.close()

        held_result = HeldResult()
        wrapper.delete_local_result_queue = held_result
        # Keep the synthetic result pending through peer startup. The unit test
        # exercises the real 500 ms expiry with a controlled clock.
        wrapper.result_deadline = time.monotonic() + 10
        overlapping = Controller.Command(Controller.Command.Action.QUEUE, selected.file_id)
        overlapping_callback = MagicMock()
        overlapping.add_callback(overlapping_callback)
        self.controller.queue_command(overlapping)
        peer = self._get_model_file_by_pair(self.tv_pair_id)
        queue = Controller.Command(Controller.Command.Action.QUEUE, peer.file_id)
        peer_callback = MagicMock()
        queue.add_callback(peer_callback)
        self.controller.queue_command(queue)
        duplicate = Controller.Command(Controller.Command.Action.DELETE_LOCAL, selected.file_id)
        duplicate_callback = MagicMock()
        duplicate.add_callback(duplicate_callback)
        try:
            self.controller.process()
            self.assertGreater(held_result.attempts, 0)
            self.assertIn(wrapper, self.controller._Controller__active_command_processes)
            overlapping_callback.on_failure.assert_called_once_with(
                "Local deletion is still pending; Queue was rejected", 409,
            )
            self._process_until(
                lambda: peer_callback.on_success.called and
                0 < (self._get_model_file_by_pair(self.tv_pair_id).local_size or 0) < peer.remote_size,
                "The peer must Queue and publish positive progress",
            )
            self.assertIn(wrapper, self.controller._Controller__active_command_processes)
            callback.on_success.assert_called_once_with()
            callback.on_failure.assert_not_called()
            self.controller.queue_command(duplicate)
            duplicate_callback.on_success.assert_not_called()
        finally:
            held_result.released = True
        self._process_until(
            lambda: wrapper not in self.controller._Controller__active_command_processes,
            "Completed Delete Local must retire after the result is released",
        )
        self.controller.process()
        callback.on_success.assert_called_once_with()
        callback.on_failure.assert_not_called()
        duplicate_callback.on_success.assert_called_once_with()
        duplicate_callback.on_failure.assert_not_called()
        peer_callback.on_success.assert_called_once_with()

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
            lambda: all(self.controller.is_path_pair_reconciled(pair) for pair in pairs),
            "Both paths must have current source and local scans",
        )

        held = Future()
        self.assertTrue(held.set_running_or_notify_cancel())
        held_file = ModelFile.build_file_id(self.duplicate_name, self.movies_pair_id)
        operation = _LftpOperation("queue", held, held_file, operation_sequence=1)
        self.controller._Controller__lftp_operation_sequences[held_file] = 1
        self.controller._Controller__lftp_operations.append(operation)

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
                self.assertIn(operation, self.controller._Controller__lftp_operations)
        finally:
            held.set_result(True)
        self.controller.process()
        self.assertNotIn(operation, self.controller._Controller__lftp_operations)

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
        self._process_until(lambda: controller.is_path_pair_reconciled(pair) and any(
            identity[0] == file_id for identity in controller.get_model_file_command_identities()
        ), "The unsafe transfer name must be visible to the normal Queue endpoint")
        start_state = controller._Controller__download_start_state
        previous = DownloadStartLifecycleEntry("suppressed", pair, datetime.now())
        start_state[file_id] = previous
        self.context.args.html_path = self.temp_dir
        store = ApiKeyStore(file_path=os.path.join(self.work_dir, "unsafe-queue-api-keys.json"))
        key = store.create_api_key("unsafe-queue", ["admin"])
        app = WebTestApp(WebAppBuilder(self.context, controller, AutoQueuePersist(), store).build(),
                         extra_environ={"HTTP_AUTHORIZATION": "Bearer " + key["secret"]})
        encoded = quote(quote(name, safe=""), safe="")
        url = f"/server/command/queue/{encoded}?{urlencode({'file_id': file_id})}"
        with ThreadPoolExecutor(max_workers=1) as http:
            request = http.submit(app.post, url, expect_errors=True)
            self._process_until(request.done, "Queue path refusal did not return")
        self.assertEqual(500, request.result().status_int)
        self.assertEqual("Transfer backend error: Model file path must be a safe relative path", request.result().text)
        self.assertEqual(0, controller._Controller__lftp_operation_sequences.get(file_id, 0))
        self.assertNotIn(file_id, controller._Controller__queue_dispatch_pending())
        self.assertNotIn(file_id, self.controller_persist.folder_resume_intents)
        self.assertIs(previous, start_state.get(file_id))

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

        self.controller.queue_command(Controller.Command(Controller.Command.Action.DELETE_LOCAL, tv_file.file_id))
        self._process_until(
            lambda: not os.path.exists(os.path.join(self.local_tv, self.duplicate_name)),
            "Timed out waiting for tv local duplicate to delete",
        )
        self.assertTrue(os.path.exists(os.path.join(self.local_movies, self.duplicate_name)))

        self.controller.queue_command(Controller.Command(Controller.Command.Action.DELETE_REMOTE, tv_file.file_id))
        self._process_until(
            lambda: not os.path.exists(os.path.join(self.remote_tv, self.duplicate_name)),
            "Timed out waiting for tv remote duplicate to delete",
        )
        self.assertTrue(os.path.exists(os.path.join(self.remote_movies, self.duplicate_name)))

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

        self.controller.refresh_path_pairs()
        self._wait_for_duplicate_roots()

        self.assertIsNotNone(self._get_model_file_by_pair(self.movies_pair_id))
        self.assertIsNotNone(self._get_model_file_by_pair(self.tv_pair_id))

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
        stage = Path(controller._Controller__get_staging_path(pair), name, complete)
        stage.parent.mkdir(parents=True)
        stage.write_bytes(content)
        os.utime(stage, ns=(stamp, stamp))
        peer_stage = Path(controller._Controller__get_staging_path(peer), peer_name, leaf)
        self.assertIsNotNone(controller._reserve_move_attempt(child_id))
        controller.start()

        def guarded_stage_ready():
            try:
                root = controller._Controller__model.get_file(file_id)
            except ModelError:
                return False
            plan = controller._Controller__queue_staging_plan(root)
            return bool(plan) and [entry.relative_path for entry in getattr(plan, "leaves", plan)] == [complete]

        self._process_until(lambda: all(controller.is_path_pair_reconciled(scope) for scope in (pair, peer))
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


if __name__ == "__main__":
    unittest.main()
