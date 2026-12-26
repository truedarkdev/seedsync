# Copyright 2026, SeedSync Contributors, All rights reserved.

import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from pathlib import Path
from threading import Event
import tempfile
import unittest
from unittest.mock import patch

from model.transfer import TransferJob, TransferKind
from transfer.destination_progress import measure
from transfer.rclone_backend import RcloneTransferBackend, RcloneTransferError
from transfer.rclone_output import TransferOutput
from common.exclude_patterns import ExactPathExclusion


class _FakePopen:
    instances = []

    def __init__(self, command, stdout=None, stderr=None, *, output=b""):
        self.command = command
        self.stdout = BytesIO(output)
        self._returncode = None
        self.terminated = False
        self.killed = False
        _FakePopen.instances.append(self)

    def poll(self):
        return self._returncode

    @property
    def returncode(self):
        return self._returncode

    def terminate(self):
        self.terminated = True
        self._returncode = -15

    def kill(self):
        self.killed = True
        self._returncode = -9


class _CompletedProcess:
    def __init__(self, stdout="obscured-password\n", stderr="", returncode=0):
        self.stdout = stdout
        self.stderr = stderr
        self.returncode = returncode


class TestRcloneTransferBackend(unittest.TestCase):
    @patch("transfer.rclone_backend.shutil.which", return_value="rclone")
    @patch("transfer.rclone_backend.subprocess.run", return_value=_CompletedProcess())
    def test_unconfirmed_cleanup_remains_owned_and_cannot_report_success(self, *_):
        backend = RcloneTransferBackend("example.test", 22, "user", password="password")
        self.addCleanup(backend.exit)
        process = _FakePopen([])
        with patch("transfer.rclone_backend.subprocess.Popen", return_value=process), \
                patch.object(TransferOutput, "start", side_effect=OSError("cannot read output")), \
                patch.object(process, "kill", side_effect=PermissionError()):
            selected = backend.queue("unreadable", False)
            self.assertTrue(process.stdout.closed)
            waiting = backend.queue("next", False)
            poll = backend.poll_transfers()
            self.assertFalse(poll.exits)
            self.assertEqual({selected.id, waiting.id}, {row.id for row in poll.statuses})
            self.assertTrue(backend.kill("next"))
            process._returncode = 0
            poll = backend.poll_transfers()
            self.assertEqual([(selected, "failed")], [(exit.identity, exit.outcome) for exit in poll.exits])
            self.assertFalse(poll.statuses)
            self.assertFalse(backend.poll_transfers().exits)

    @patch("transfer.rclone_backend.shutil.which", return_value="rclone")
    @patch("transfer.rclone_backend.subprocess.run", return_value=_CompletedProcess())
    def test_failed_output_start_keeps_the_child_owned_until_reaped(self, *_):
        create = subprocess.Popen
        backend = RcloneTransferBackend("example.test", 22, "user", password="password")
        backend.num_parallel_jobs = 2
        entered, release, launched = Event(), Event(), Event()
        backend.start_launch_workers(launched.set)
        children = []
        peers = []

        def start(command, **kwargs):
            if command[-1] != "held":
                peers.append(command[-1])
                return _FakePopen(command, **kwargs)
            child = create([sys.executable, "-c", "import time; time.sleep(20)"], **kwargs)
            children.append(child)
            wait = child.wait

            def hold(*args, **kwargs):
                entered.set()
                assert release.wait(5)
                return wait(*args, **kwargs)

            child.wait = hold
            return child

        def attach(reader, process):
            if process in children:
                raise OSError("injected output attachment failure")
            reader._drain(process.stdout)

        with patch("transfer.rclone_backend.subprocess.Popen", side_effect=start), \
                patch.object(TransferOutput, "start", attach), ThreadPoolExecutor(4) as pool:
            try:
                selected = backend.queue("held", False)
                self.assertTrue(entered.wait(2), "The failed launch lost ownership before reaping")
                peer = pool.submit(backend.queue, "peer", False).result(timeout=1)
                self.assertTrue(launched.wait(2))
                waiting = pool.submit(backend.queue, "waiting", False).result(timeout=1)
                poll = pool.submit(backend.poll_transfers).result(timeout=1)
                self.assertEqual({selected.id, peer.id, waiting.id}, {row.id for row in poll.statuses})
                self.assertEqual(["peer"], peers)
                self.assertFalse(poll.exits)
                self.assertTrue(pool.submit(backend.kill, "held").result(timeout=1))
                launched.clear()
                release.set()
                self.assertTrue(launched.wait(2))
                self.assertIsNotNone(children[0].returncode)
                self.assertTrue(children[0].stdout.closed)
                poll = backend.poll_transfers()
                self.assertEqual([(selected, "cancelled")], [(exit.identity, exit.outcome) for exit in poll.exits])
                self.assertFalse(backend.poll_transfers().exits)
            finally:
                release.set()
                for child in children:
                    if child.poll() is None:
                        child.kill()
                    child.wait(timeout=2)
                    child.stdout.close()
                backend.exit()

    @patch("transfer.rclone_backend.shutil.which", return_value="rclone")
    @patch("transfer.rclone_backend.subprocess.run", return_value=_CompletedProcess())
    def test_background_launch_failure_releases_the_reserved_slot(self, *_):
        backend = RcloneTransferBackend("example.test", 22, "user", password="password")
        self.addCleanup(backend.exit)
        settled = Event()
        backend.start_launch_workers(settled.set)
        with patch("transfer.rclone_backend.subprocess.Popen", side_effect=[PermissionError(), _FakePopen([])]):
            rejected = backend.queue("first", False)
            self.assertTrue(settled.wait(2))
            settled.clear()
            peer = backend.queue("peer", False)
            self.assertTrue(settled.wait(2))
            poll = backend.poll_transfers()
            self.assertEqual([(rejected, "failed")], [(exit.identity, exit.outcome) for exit in poll.exits])
            self.assertEqual([peer.id], [row.id for row in poll.statuses])
            with self.assertRaises(RcloneTransferError):
                backend.raise_pending_error()
            self.assertFalse(backend.poll_transfers().exits)

    @patch("transfer.rclone_backend.shutil.which", return_value="rclone")
    @patch("transfer.rclone_backend.subprocess.run", return_value=_CompletedProcess())
    def test_held_launch_reserves_one_slot_and_stop_owns_a_late_process(self, *_):
        for background in (False, True):
            with self.subTest(background=background), tempfile.TemporaryDirectory() as root:
                backend = RcloneTransferBackend("example.test", 22, "user", password="password")
                backend.set_base_local_dir_path(root)
                backend.num_parallel_jobs = 2
                entered, release, launched = Event(), Event(), Event()
                processes = {}

                def start(command, **kwargs):
                    name = Path(command[-1]).name
                    if name == "held":
                        entered.set()
                        self.assertTrue(release.wait(5))
                    processes[name] = _FakePopen(command, **kwargs)
                    return processes[name]

                with patch("transfer.rclone_backend.subprocess.Popen", side_effect=start), ThreadPoolExecutor(4) as pool:
                    try:
                        if background:
                            backend.start_launch_workers(launched.set)
                        held = pool.submit(backend.queue, "held", False)
                        self.assertTrue(entered.wait(2))
                        if background:
                            self.assertIsNotNone(held.result(timeout=1))
                        peer = pool.submit(backend.queue, "peer", False).result(timeout=1)
                        if background:
                            self.assertTrue(launched.wait(2))
                        self.assertIn("peer", processes)
                        Path(root, "peer").write_bytes(b"partial")
                        waiting = pool.submit(backend.queue, "waiting", False).result(timeout=1)
                        rows = {r.name: r for r in pool.submit(backend.status).result(timeout=1)}
                        if background:
                            # The controller polls without waiting for storage. Observe
                            # the next result while the other launch is still held.
                            self.assertIsNone(rows["peer"].total_transfer_state.size_local)
                            sample = backend._RcloneTransferBackend__running_jobs[peer.id].progress.pending
                            sample.result(timeout=1)
                            rows = {r.name: r for r in pool.submit(backend.status).result(timeout=1)}
                        self.assertEqual(7, rows["peer"].total_transfer_state.size_local)
                        self.assertEqual(rows["held"].State.QUEUED, rows["held"].state)
                        self.assertEqual(rows["waiting"].State.QUEUED, rows["waiting"].state)
                        self.assertNotIn("waiting", processes)
                        self.assertTrue(pool.submit(backend.kill, "peer").result(timeout=1))
                        self.assertTrue(pool.submit(backend.kill, "held").result(timeout=1))
                        launched.clear()
                        release.set()
                        submitted = held.result(timeout=2)
                        if background:
                            self.assertTrue(launched.wait(2))
                        self.assertTrue(processes["held"].terminated)
                        poll = backend.poll_transfers()
                        self.assertEqual({(submitted, "cancelled"), (peer, "cancelled")},
                                         {(exit.identity, exit.outcome) for exit in poll.exits})
                        self.assertEqual([waiting.id], [row.id for row in poll.statuses])
                        self.assertFalse(backend.poll_transfers().exits)
                    finally:
                        release.set()
                        backend.exit()

    @patch("transfer.rclone_backend.shutil.which", return_value="rclone")
    @patch("transfer.rclone_backend.subprocess.run", return_value=_CompletedProcess())
    def test_exit_joins_late_launch_before_config_cleanup(self, *_):
        backend = RcloneTransferBackend("example.test", 22, "user", password="password")
        entered, release = Event(), Event()
        process = _FakePopen([])
        path = Path(backend._RcloneTransferBackend__config_path)

        def held(*args, **kwargs):
            entered.set()
            self.assertTrue(release.wait(5))
            self.assertTrue(path.is_file())
            return process

        with patch("transfer.rclone_backend.subprocess.Popen", side_effect=held), ThreadPoolExecutor(2) as pool:
            backend.start_launch_workers(lambda: None)
            backend.queue("held", False)
            try:
                self.assertTrue(entered.wait(2))
                closing = pool.submit(backend.exit)
                changed = backend._RcloneTransferBackend__changed
                with changed:
                    self.assertTrue(changed.wait_for(lambda: backend._RcloneTransferBackend__closing, 1))
                self.assertFalse(closing.done())
                with self.assertRaises(RcloneTransferError):
                    backend.queue("late", False)
            finally:
                release.set()
            closing.result(timeout=3)
            self.assertTrue(process.terminated or process.killed)
            self.assertFalse(path.exists())

    def test_measurement_skips_exact_exclusions_and_rejects_sparse_lengths(self):
        with tempfile.TemporaryDirectory() as root:
            Path(root, "nested").mkdir()
            Path(root, "nested", "done").write_bytes(b"finished")
            Path(root, "active").write_bytes(b"new")
            self.assertEqual(3, measure(root, True, frozenset({"nested/done"})).size)
            with open(Path(root, "sparse"), "wb") as stream:
                stream.truncate(1024 * 1024)
            if hasattr(os.stat(root), "st_blocks"):
                self.assertIsNone(measure(root, True).size)


    @patch("transfer.rclone_backend.shutil.which", return_value="rclone")
    @patch("transfer.rclone_backend.subprocess.run", return_value=_CompletedProcess())
    @patch("transfer.rclone_backend.subprocess.Popen", side_effect=_FakePopen)
    def test_terminal_batch_survives_launch_and_finalize_errors(self, popen, *_):
        for finalize_error in (False, True):
            with self.subTest(finalize_error=finalize_error), tempfile.TemporaryDirectory() as root:
                backend = RcloneTransferBackend("example.test", 22, "user", password="password")
                self.addCleanup(backend.exit)
                backend.set_base_local_dir_path(root)
                backend.use_temp_file = finalize_error
                popen.side_effect = _FakePopen
                first = backend.queue("first", False)
                second = backend.queue("second", False)
                _FakePopen.instances[-1]._returncode = 0
                popen.side_effect = PermissionError()
                # A missing temporary file cannot be finalized. A failed
                # spawn for the accepted peer cannot hide either result.
                poll = backend.poll_transfers()
                self.assertEqual([], poll.statuses)
                self.assertEqual([(first, "failed" if finalize_error else "succeeded"), (second, "failed")],
                                 [(exit.identity, exit.outcome) for exit in poll.exits])
                self.assertFalse(backend.poll_transfers().exits)
                with self.assertRaises(RcloneTransferError):
                    backend.raise_pending_error()

    @patch("transfer.rclone_backend.shutil.which", return_value="rclone")
    @patch("transfer.rclone_backend.subprocess.run", return_value=_CompletedProcess())
    @patch("transfer.rclone_backend.subprocess.Popen", side_effect=_FakePopen)
    def test_short_jobs_emit_one_terminal_fact_bound_to_submission(self, *_):
        with tempfile.TemporaryDirectory() as root:
            backend = RcloneTransferBackend("example.test", 22, "user", password="password")
            self.addCleanup(backend.exit)
            backend.set_base_local_dir_path(root)
            for outcome in ("failed", "cancelled", "succeeded"):
                job = backend.queue("item", False)
                self.assertIsInstance(job, TransferJob)
                self.assertEqual(job.kind, TransferKind.MEASURED_FILE.value)
                if outcome == "cancelled":
                    self.assertTrue(backend.kill("item"))
                else:
                    _FakePopen.instances[-1]._returncode = 0 if outcome == "succeeded" else 7
                poll = backend.poll_transfers()
                self.assertEqual([], poll.statuses)
                self.assertTrue(poll.healthy and poll.complete)
                self.assertEqual([(job, outcome)], [(exit.identity, exit.outcome) for exit in poll.exits])
                self.assertFalse(backend.poll_transfers().exits)

    @patch("transfer.rclone_backend.shutil.which", return_value="rclone")
    @patch("transfer.rclone_backend.subprocess.run", return_value=_CompletedProcess())
    @patch("transfer.rclone_backend.subprocess.Popen", side_effect=_FakePopen)
    def test_missing_and_failed_samples_do_not_invent_zero_or_a_rate(self, *_):
        with tempfile.TemporaryDirectory() as root:
            backend = RcloneTransferBackend("example.test", 22, "user", password="password")
            self.addCleanup(backend.exit)
            backend.set_base_local_dir_path(root)
            backend.queue("item", False)
            item = Path(root, "item")
            self.assertIsNone(backend.status()[0].total_transfer_state.size_local)
            item.touch()
            measured = backend.status()[0].total_transfer_state
            self.assertEqual(0, measured.size_local)
            self.assertIsNone(measured.speed)
            with patch("os.stat", side_effect=PermissionError()):
                self.assertIsNone(backend.status()[0].total_transfer_state.size_local)
            item.write_bytes(b"partial")
            recovered = backend.status()[0].total_transfer_state
            self.assertEqual(7, recovered.size_local)
            self.assertIsNone(recovered.speed)

    @patch("transfer.rclone_backend.shutil.which", return_value="rclone")
    @patch("transfer.rclone_backend.subprocess.run", return_value=_CompletedProcess())
    @patch("transfer.rclone_backend.subprocess.Popen", side_effect=_FakePopen)
    def test_blocked_folder_measurement_leaves_queue_status_and_stop_available(self, *_):
        entered, release = Event(), Event()
        original = os.scandir

        def held(path):
            if path == folder:
                entered.set()
                if not release.wait(5):
                    raise AssertionError("directory walk blocked caller")
            return original(path)

        with tempfile.TemporaryDirectory() as root, ThreadPoolExecutor(max_workers=1) as pool:
            folder = os.path.join(root, "folder")
            os.mkdir(folder)
            Path(root, "item").write_bytes(b"data")
            backend = RcloneTransferBackend("example.test", 22, "user", password="password")
            backend.num_parallel_jobs = 2
            backend.set_base_local_dir_path(root)
            self.addCleanup(backend.exit)
            with patch("os.scandir", side_effect=held):
                try:
                    pool.submit(backend.queue, "folder", True).result(timeout=2)
                    pool.submit(backend.status).result(timeout=2)
                    self.assertTrue(entered.wait(2))
                    pool.submit(backend.queue, "item", False).result(timeout=2)
                    rows = {r.name: r for r in pool.submit(backend.status).result(timeout=2)}
                    self.assertEqual(4, rows["item"].total_transfer_state.size_local)
                    self.assertIsNone(rows["folder"].total_transfer_state.size_local)
                    self.assertTrue(pool.submit(backend.kill, "folder").result(timeout=2))
                finally:
                    release.set()
            self.assertEqual(["item"], [r.name for r in backend.status()])

    @patch("transfer.rclone_backend.shutil.which", return_value="rclone")
    @patch("transfer.rclone_backend.subprocess.Popen", side_effect=_FakePopen)
    def test_controller_file_measurement_does_not_block_status(self, *_):
        with tempfile.TemporaryDirectory() as root, ThreadPoolExecutor(2) as pool:
            backend = RcloneTransferBackend("example.test", 22, "user", password=None, use_ssh_key=True)
            entered, release, launched = Event(), Event(), Event()
            backend.start_launch_workers(launched.set)
            backend.num_parallel_jobs = 2
            backend.set_base_local_dir_path(root)
            stat = os.stat

            def held(path, **kwargs):
                if path == os.path.join(root, "slow"):
                    entered.set()
                    self.assertTrue(release.wait(5))
                return stat(path, **kwargs)

            try:
                first = backend.queue("slow", False)
                self.assertTrue(launched.wait(2))
                launched.clear()
                Path(root, "peer").write_bytes(b"ok")
                with patch("os.stat", side_effect=held):
                    poll = pool.submit(backend.poll_transfers)
                    self.assertTrue(entered.wait(2))
                    self.assertEqual([first.id], [r.id for r in poll.result(timeout=1).statuses])
                    peer = backend.queue("peer", False)
                    self.assertTrue(launched.wait(2))
                    for _ in range(100):
                        samples = {r.id: r.total_transfer_state.size_local for r in backend.status()}
                        if samples.get(peer.id) == 2:
                            break
                        release.wait(.01)
                    self.assertEqual({first.id: None, peer.id: 2}, samples)
                    self.assertTrue(backend.kill("slow"))
                    self.assertEqual([peer.id], [r.id for r in backend.status()])
            finally:
                release.set()
                backend.exit()

    @patch("transfer.rclone_backend.shutil.which", return_value="rclone")
    @patch("transfer.rclone_backend.subprocess.Popen", side_effect=_FakePopen)
    def test_rename_keeps_ownership_without_blocking_the_controller(self, *_):
        for fail in (False, True):
            with self.subTest(fail=fail), tempfile.TemporaryDirectory() as root, ThreadPoolExecutor(1) as pool:
                backend = RcloneTransferBackend("example.test", 22, "user", password=None, use_ssh_key=True)
                entered, release, wake = Event(), Event(), Event()
                backend.start_launch_workers(wake.set)
                backend.num_parallel_jobs = 2
                backend.use_temp_file = True
                backend.set_base_local_dir_path(root)
                source, target = Path(root, "item.lftp"), Path(root, "item")
                source.write_bytes(b"complete")
                replace = os.replace

                def held(old, new):
                    entered.set()
                    self.assertTrue(release.wait(5))
                    if fail:
                        raise PermissionError()
                    replace(old, new)

                try:
                    first = backend.queue("item", False)
                    self.assertTrue(wake.wait(2))
                    wake.clear()
                    _FakePopen.instances[-1]._returncode = 0
                    with patch("transfer.rclone_backend.os.replace", side_effect=held) as publish:
                        poll = pool.submit(backend.poll_transfers)
                        self.assertTrue(entered.wait(2))
                        self.assertEqual([first.id], [r.id for r in poll.result(timeout=1).statuses])
                        self.assertFalse(backend.kill("item"))
                        peer = backend.queue("peer", False)
                        self.assertTrue(wake.wait(2))
                        wake.clear()
                        self.assertEqual({first.id, peer.id}, {r.id for r in backend.status()})
                        self.assertTrue(backend.kill("peer"))
                        self.assertEqual([(peer, "cancelled")], [(x.identity, x.outcome) for x in backend.poll_transfers().exits])
                        self.assertFalse(target.exists())
                        release.set()
                        self.assertTrue(wake.wait(2))
                        result = backend.poll_transfers()
                        self.assertEqual([], result.statuses)
                        self.assertEqual([(first, "failed" if fail else "succeeded")],
                                         [(x.identity, x.outcome) for x in result.exits])
                        self.assertFalse(backend.poll_transfers().exits)
                        publish.assert_called_once_with(str(source), str(target))
                        self.assertEqual(b"complete", (source if fail else target).read_bytes())
                        if fail:
                            with self.assertRaises(RcloneTransferError):
                                backend.raise_pending_error()
                finally:
                    release.set()
                    backend.exit()

    @patch("transfer.rclone_backend.shutil.which", return_value="rclone")
    @patch("transfer.rclone_backend.subprocess.Popen", side_effect=_FakePopen)
    def test_shutdown_drains_a_committed_rename(self, *_):
        with tempfile.TemporaryDirectory() as root, ThreadPoolExecutor(1) as pool:
            backend = RcloneTransferBackend("example.test", 22, "user", password=None, use_ssh_key=True)
            backend.set_base_local_dir_path(root)
            backend.use_temp_file = True
            config = Path(backend._RcloneTransferBackend__config_path)
            entered, release, wake = Event(), Event(), Event()
            backend.start_launch_workers(wake.set)
            Path(root, "item.lftp").write_bytes(b"finished")
            replace = os.replace

            def held(old, new):
                entered.set()
                self.assertTrue(release.wait(5))
                replace(old, new)

            with patch("transfer.rclone_backend.os.replace", side_effect=held):
                try:
                    job = backend.queue("item", False)
                    self.assertTrue(wake.wait(2))
                    _FakePopen.instances[-1]._returncode = 0
                    self.assertEqual([job.id], [row.id for row in backend.status()])
                    self.assertTrue(entered.wait(2))
                    closing = pool.submit(backend.exit)
                    condition = backend._RcloneTransferBackend__changed
                    with condition:
                        self.assertTrue(condition.wait_for(lambda: backend._RcloneTransferBackend__closing, 1))
                    self.assertFalse(closing.done())
                    self.assertTrue(config.exists())
                finally:
                    release.set()
                closing.result(timeout=2)
                self.assertEqual(b"finished", Path(root, "item").read_bytes())
                self.assertFalse(config.exists())

    def setUp(self):
        _FakePopen.instances = []
        # These process doubles have all output ready before the first poll.
        # The subprocess tests exercise asynchronous pipe ownership.
        self.enterContext(patch.object(TransferOutput, "start", lambda reader, process: reader._drain(process.stdout)))

    @patch("transfer.rclone_backend.shutil.which", return_value="rclone")
    @patch("transfer.rclone_backend.subprocess.run", return_value=_CompletedProcess())
    @patch("transfer.rclone_backend.subprocess.Popen", side_effect=_FakePopen)
    def test_queue_starts_running_job_and_reports_status(self, _mock_popen, _mock_run, _mock_which):
        with tempfile.TemporaryDirectory(prefix="test_rclone_backend_") as temp_dir:
            backend = RcloneTransferBackend(
                address="remote.server.com",
                port=22,
                user="user",
                password="password",
            )
            backend.set_base_remote_dir_path("/remote")
            backend.set_base_local_dir_path(temp_dir)
            backend.use_temp_file = True

            backend.queue("movie.mkv", False)

            self.assertEqual(1, len(_FakePopen.instances))
            command = _FakePopen.instances[0].command
            self.assertEqual("copyto", command[1])
            self.assertTrue(command[-1].endswith("movie.mkv.lftp"))

            with open(os.path.join(temp_dir, "movie.mkv.lftp"), "wb") as handle:
                handle.write(b"x" * 128)

            statuses = backend.status()
            self.assertEqual(1, len(statuses))
            self.assertEqual("movie.mkv", statuses[0].name)
            self.assertEqual(128, statuses[0].total_transfer_state.size_local)

    @patch("transfer.rclone_backend.shutil.which", return_value="rclone")
    @patch("transfer.rclone_backend.subprocess.run", return_value=_CompletedProcess())
    @patch("transfer.rclone_backend.subprocess.Popen", side_effect=_FakePopen)
    def test_queue_renders_typed_exact_paths_as_root_anchored_literals(self, _mock_popen, _mock_run, _mock_which):
        with tempfile.TemporaryDirectory(prefix="test_rclone_backend_") as temp_dir:
            backend = RcloneTransferBackend(
                address="remote.server.com", port=22, user="user", password="password"
            )
            backend.set_base_remote_dir_path("/remote")
            backend.set_base_local_dir_path(temp_dir)

            backend.queue(
                "show",
                True,
                exclude_patterns=[
                    "*.nfo",
                    ExactPathExclusion("E06.mkv"),
                    ExactPathExclusion(r"nested/[E07]*?,comma\name.mkv"),
                ],
            )

            command = _FakePopen.instances[0].command
            exclusions = [command[index + 1] for index, value in enumerate(command[:-1]) if value == "--exclude"]
            self.assertEqual(
                ["*.nfo", "/E06.mkv", r"/nested/\[E07]\*\?,comma\\name.mkv"],
                exclusions,
            )

    @patch("transfer.rclone_backend.shutil.which", return_value="rclone")
    @patch("transfer.rclone_backend.subprocess.run", return_value=_CompletedProcess())
    @patch("transfer.rclone_backend.subprocess.Popen", side_effect=_FakePopen)
    def test_status_reaps_successful_file_and_renames_temp_file(self, _mock_popen, _mock_run, _mock_which):
        with tempfile.TemporaryDirectory(prefix="test_rclone_backend_") as temp_dir:
            backend = RcloneTransferBackend(
                address="remote.server.com",
                port=22,
                user="user",
                password="password",
            )
            backend.set_base_remote_dir_path("/remote")
            backend.set_base_local_dir_path(temp_dir)
            backend.use_temp_file = True

            backend.queue("movie.mkv", False)

            temp_path = os.path.join(temp_dir, "movie.mkv.lftp")
            final_path = os.path.join(temp_dir, "movie.mkv")
            with open(temp_path, "wb") as handle:
                handle.write(b"x" * 64)

            _FakePopen.instances[0]._returncode = 0
            statuses = backend.status()

            self.assertEqual([], statuses)
            self.assertFalse(os.path.exists(temp_path))
            self.assertTrue(os.path.exists(final_path))

    @patch("transfer.rclone_backend.shutil.which", return_value="rclone")
    @patch("transfer.rclone_backend.subprocess.run", return_value=_CompletedProcess())
    @patch("transfer.rclone_backend.subprocess.Popen", side_effect=_FakePopen)
    def test_kill_terminates_matching_running_job(self, _mock_popen, _mock_run, _mock_which):
        with tempfile.TemporaryDirectory(prefix="test_rclone_backend_") as temp_dir:
            backend = RcloneTransferBackend(
                address="remote.server.com",
                port=22,
                user="user",
                password="password",
            )
            backend.set_base_remote_dir_path("/remote")
            backend.set_base_local_dir_path(temp_dir)
            backend.queue("movie.mkv", False)

            self.assertTrue(backend.kill("movie.mkv"))
            self.assertTrue(_FakePopen.instances[0].terminated)

    @patch("transfer.rclone_backend.shutil.which", return_value="rclone")
    @patch("transfer.rclone_backend.subprocess.run", return_value=_CompletedProcess())
    def test_exposes_controller_runtime_transfer_surface(self, _mock_run, _mock_which):
        backend = RcloneTransferBackend(
            address="remote.server.com",
            port=22,
            user="user",
            password="password",
        )

        for attribute_name in (
            "set_base_logger",
            "set_base_remote_dir_path",
            "set_base_local_dir_path",
            "set_path_pairs",
            "queue",
            "kill",
            "kill_all",
            "status",
            "raise_pending_error",
            "exit",
            "set_verbose_logging",
            "last_status_poll_healthy",
            "num_parallel_jobs",
            "num_parallel_files",
            "num_connections_per_root_file",
            "num_connections_per_dir_file",
            "num_max_total_connections",
            "use_temp_file",
            "rate_limit",
            "net_socket_buffer",
            "temp_file_name",
            "xfer_verify",
            "xfer_verify_command",
        ):
            self.assertTrue(hasattr(backend, attribute_name), attribute_name)

    @patch("transfer.rclone_backend.shutil.which", return_value=None)
    def test_init_rejects_missing_rclone_executable_with_controlled_error(self, _mock_which):
        with self.assertRaises(RcloneTransferError) as error:
            RcloneTransferBackend(
                address="remote.server.com",
                port=22,
                user="user",
                password="password",
            )

        self.assertIn("available on PATH", str(error.exception))

    @patch("transfer.rclone_backend.shutil.which", return_value="rclone")
    @patch("transfer.rclone_backend.subprocess.run", return_value=_CompletedProcess())
    def test_key_auth_does_not_write_or_use_stale_password(self, mock_run, _mock_which):
        backend = RcloneTransferBackend(
            address="remote.server.com",
            port=22,
            user="user",
            password="stale-password",
            use_ssh_key=True,
        )

        self.assertEqual(0, mock_run.call_count)
        with open(backend._RcloneTransferBackend__config_path, "r", encoding="utf-8") as config_file:
            config_text = config_file.read()
        self.assertIn("key_use_agent = true", config_text)
        self.assertNotIn("pass =", config_text)

    @patch("transfer.rclone_backend.shutil.which", return_value="rclone")
    def test_init_rejects_control_characters_in_host_field(self, _mock_which):
        with self.assertRaises(RcloneTransferError) as error:
            RcloneTransferBackend(
                address="remote.server.com\npass = injected",
                port=22,
                user="user",
                password=None,
            )

        self.assertIn("control characters", str(error.exception))

    @patch("transfer.rclone_backend.shutil.which", return_value="rclone")
    def test_init_rejects_control_characters_in_user_field(self, _mock_which):
        with self.assertRaises(RcloneTransferError) as error:
            RcloneTransferBackend(
                address="remote.server.com",
                port=22,
                user="user\r\nshell = injected",
                password=None,
            )

        self.assertIn("control characters", str(error.exception))

    @patch("transfer.rclone_backend.shutil.which", return_value="rclone")
    @patch("transfer.rclone_backend.subprocess.run", return_value=_CompletedProcess())
    @patch("transfer.rclone_backend.subprocess.Popen", side_effect=FileNotFoundError("missing rclone"))
    def test_queue_surfaces_missing_binary_as_controlled_error(self, _mock_popen, _mock_run, _mock_which):
        with tempfile.TemporaryDirectory(prefix="test_rclone_backend_") as temp_dir:
            backend = RcloneTransferBackend(
                address="remote.server.com",
                port=22,
                user="user",
                password="password",
            )
            backend.set_base_remote_dir_path("/remote")
            backend.set_base_local_dir_path(temp_dir)

            with self.assertRaises(RcloneTransferError) as error:
                backend.queue("movie.mkv", False)

        self.assertIn("available on PATH", str(error.exception))

    @patch("transfer.rclone_backend.shutil.which", return_value="rclone")
    @patch("transfer.rclone_backend.subprocess.run", return_value=_CompletedProcess())
    @patch("transfer.rclone_backend.subprocess.Popen", side_effect=_FakePopen)
    def test_pending_error_redacts_temp_rclone_config_path(self, _mock_popen, _mock_run, _mock_which):
        with tempfile.TemporaryDirectory(prefix="test_rclone_backend_") as temp_dir:
            backend = RcloneTransferBackend(
                address="remote.server.com",
                port=22,
                user="user",
                password="password",
            )
            backend.set_base_remote_dir_path("/remote")
            backend.set_base_local_dir_path(temp_dir)
            output = f"config file {backend._RcloneTransferBackend__config_path} failed".encode()
            _mock_popen.side_effect = lambda *a, **kw: _FakePopen(*a, **kw, output=output)
            backend.queue("movie.mkv", False)
            _FakePopen.instances[0]._returncode = 1

            backend.status()
            with self.assertRaises(RcloneTransferError) as error:
                backend.raise_pending_error()

        self.assertNotIn(backend._RcloneTransferBackend__config_path, str(error.exception))
        self.assertIn("<rclone-config>", str(error.exception))
