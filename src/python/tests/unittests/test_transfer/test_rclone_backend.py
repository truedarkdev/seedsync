# Copyright 2026, SeedSync Contributors, All rights reserved.

import os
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
