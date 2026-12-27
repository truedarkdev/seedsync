# Copyright 2017, Inderpreet Singh, All rights reserved.

import hashlib
import json
import logging
import os
import re
import shutil
import struct
import select
import socket
import sys
import tempfile
import threading
import time
import unittest
import stat
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock
from unittest.mock import call
from unittest.mock import patch
from io import BytesIO, StringIO

import pexpect
import pytest
from pexpect.expect import Expecter, searcher_re

from tests.utils import TestUtils, requires_live_ssh
from tests.unittests.test_lftp import patch_lftp_os
from common import ConfigError
from common.breadcrumb_trace import BreadcrumbTraceCollector
from common.exclude_patterns import ExactPathExclusion
from common.lftp_status import MAX_LFTP_PGET_STATUS_BYTES, parse_lftp_pget_status_bytes
from lftp import Lftp, LftpJobStatus, LftpError, LftpJobStatusParser, LftpJobStatusParserError
from lftp.lftp import _lftp_diagnostic_exception_family
import lftp.lftp as lftp_mod


# noinspection PyPep8Naming,SpellCheckingInspection
pytestmark = pytest.mark.timeout(5)

@pytest.mark.parametrize("scenario", [
    "missing_prompt", "late_marker", "missing_marker", "terminal_error", "shutdown_timeout", "stop_timeout",
])
@pytest.mark.timeout(8)
def test_cancel_reply_fences_the_next_command(tmp_path, scenario):
    # Force both omitted and misleading early prompts through a real PTY.
    commands = tmp_path / "commands.txt"
    emitter = tmp_path / "cancel_reply.py"
    emitter.write_text(r'''
import os, sys, time
prompt = "lftp probe@fixture.invalid:~> "
def reply(data):
    sys.stdout.write(data)
    sys.stdout.flush()
reply(prompt)
for line in sys.stdin:
    command = line.strip()
    with open(sys.argv[2], "a", encoding="utf-8") as events:
        events.write(command.split(" ")[0] + "\n")
    if command.startswith("kill "):
        if sys.argv[1] != "missing_prompt":
            reply(prompt)
        continue
    if command.startswith("echo "):
        if sys.argv[1] in ("missing_marker", "shutdown_timeout", "stop_timeout"):
            reply(prompt)
            continue
        if sys.argv[1] in ("late_marker", "terminal_error"):
            while not os.path.exists(sys.argv[2] + ".release"):
                time.sleep(0.005)
        if sys.argv[1] == "terminal_error":
            reply("Login failed: private-error\n")
        reply(command.split(" ")[1] + "\n[0] Done (queue)\n")
    reply(prompt)
''', encoding="utf-8")
    real_spawn = pexpect.spawn

    def spawn(_filename, _args, **kwargs):
        return real_spawn(sys.executable, [str(emitter), scenario, str(commands)], **kwargs)

    with patch.object(lftp_mod.pexpect, "spawn", side_effect=spawn):
        backend = Lftp("fixture.invalid", 22, "probe", None)
    try:
        if scenario == "shutdown_timeout":
            with pytest.raises(LftpError, match="not acknowledged during shutdown"):
                backend.exit()
            assert not backend._Lftp__process.isalive()
            assert commands.read_text().splitlines()[-2:] == ["kill", "echo"]
            return
        if scenario == "stop_timeout":
            with pytest.raises(LftpError, match="cancellation response is still pending"):
                backend._Lftp__run_command("kill 2", require_prompt_ready=False, low_latency=True)
            assert not backend.status()
            assert not backend.last_status_poll_healthy
            assert commands.read_text().splitlines()[-2:] == ["kill", "echo"]
            return
        backend.kill_all()
        if scenario == "missing_marker":
            with pytest.raises(LftpError, match="still pending"):
                backend.queue("later", False, allow_resume=False)
            with pytest.raises(LftpError, match="still pending"):
                backend.exit()
            assert not backend._Lftp__process.isalive()
            assert commands.read_text().splitlines()[-2:] == ["kill", "echo"]
            return
        if scenario in ("late_marker", "terminal_error"):
            release = tmp_path / "commands.txt.release"
            if scenario == "terminal_error":
                release.touch()
            assert backend.status() == []
            assert not backend.last_status_poll_healthy
            assert "jobs" not in commands.read_text().splitlines()
            if scenario == "terminal_error":
                with pytest.raises(LftpError, match="^Lftp status terminal reported a backend error$"):
                    backend.raise_pending_error()
            else:
                release.touch()
        assert backend.status() == []
        assert backend.last_status_poll_healthy
        assert commands.read_text().splitlines()[-3:] == ["kill", "echo", "jobs"]
    finally:
        backend.force_close()


class TestLftp(unittest.TestCase):
    temp_dir = None

    @classmethod
    def setUpClass(cls):
        if os.name == "nt":
            return
        # Create a temp directory
        TestLftp.temp_dir = tempfile.mkdtemp(prefix="test_lftp_")
        print(f"Temp dir: {TestLftp.temp_dir}")

        # Allow group access for the seedsynctest account
        TestUtils.chmod_from_to(TestLftp.temp_dir, tempfile.gettempdir(), 0o775)

        # Create some test directories
        # remote [dir] for remote path
        #   a [dir]
        #     aa [file,       24*1024 bytes]
        #     ab [file,  2*1024*1024 bytes]
        #   b [dir]
        #     ba [dir]
        #       baa [file, 128*1024 bytes]
        #       bab [file, 128*1024 bytes]
        #     bb [file, 128*1024 bytes]
        #   c [file, 1234 bytes]
        #   "d d" [file, 128*1024 bytes]
        #   "e e" [dir]
        #     "e e a" [file, 128*1024 bytes]
        #   áßç [dir]
        #     dőÀ [file, 128*1024 bytes]
        #   üæÒ [file, 256*1024 bytes]
        # local [dir] for local path, cleared before every test

        def my_mkdir(*args):
            os.mkdir(os.path.join(TestLftp.temp_dir, *args))

        def my_touch(size, *args):
            path = os.path.join(TestLftp.temp_dir, *args)
            with open(path, 'wb') as f:
                f.write(bytearray([0xff]*size))

        def my_mkdir_latin(*args):
            if os.name == "nt":
                path = os.path.join(
                    TestLftp.temp_dir,
                    *(arg.decode("latin-1") if isinstance(arg, (bytes, bytearray)) else arg for arg in args)
                )
            else:
                path = os.path.join(os.fsencode(TestLftp.temp_dir), *args)
            os.mkdir(path)

        def my_touch_latin(size, *args):
            if os.name == "nt":
                path = os.path.join(
                    TestLftp.temp_dir,
                    *(arg.decode("latin-1") if isinstance(arg, (bytes, bytearray)) else arg for arg in args)
                )
            else:
                path = os.path.join(os.fsencode(TestLftp.temp_dir), *args)
            with open(path, 'wb') as f:
                f.write(bytearray([0xff]*size))

        my_mkdir("remote")
        my_mkdir("remote", "a")
        my_touch(24*1024, "remote", "a", "aa")
        my_touch(24*1024*1024, "remote", "a", "ab")
        my_mkdir("remote", "b")
        my_mkdir("remote", "b", "ba")
        my_touch(128*1024, "remote", "b", "ba", "baa")
        my_touch(128*1024, "remote", "b", "ba", "bab")
        my_touch(128*1024, "remote", "b", "bb")
        my_touch(1234, "remote", "c")
        my_touch(128*1024, "remote", "d d")
        my_mkdir("remote", "e e")
        my_touch(128*1024, "remote", "e e", "e e a")
        my_mkdir("remote", "áßç")
        my_touch(128*1024, "remote", "áßç", "dőÀ")
        my_touch(256*1024, "remote", "üæÒ")
        my_mkdir_latin(b"remote", b"f\xe9g")
        my_touch_latin(128*1024, b"remote", b"f\xe9g", b"d\xe9f")
        my_touch_latin(256*1024, b"remote", b"g\xe9h")
        my_mkdir_latin(b"remote", b"latin")
        my_touch_latin(128*1024, b"remote", b"latin", b"d\xe9f")
        my_mkdir("local")

    @classmethod
    def tearDownClass(cls):
        if TestLftp.temp_dir is None:
            return
        # Cleanup
        shutil.rmtree(TestLftp.temp_dir)

    @staticmethod
    def _build_test_lftp():
        lftp = Lftp.__new__(Lftp)
        lftp.logger = MagicMock()
        lftp._Lftp__path_pairs_by_id = {}
        lftp._Lftp__base_remote_dir_path = "/remote/default"
        lftp._Lftp__base_local_dir_path = "/local/default"
        lftp._Lftp__run_command = MagicMock(return_value="")
        lftp._Lftp__pending_error = None
        lftp._Lftp__last_command_timed_out = False
        lftp._Lftp__last_status_poll_healthy = True
        return lftp

    @staticmethod
    def _build_status_poll_test_lftp(send_side_effect=None):
        lftp = Lftp.__new__(Lftp)
        lftp.logger = MagicMock()
        lftp._Lftp__expect_pattern = "prompt>"
        lftp._Lftp__timeout = 30
        lftp._Lftp__log_command_output = False
        lftp._Lftp__pending_error = None
        lftp._Lftp__consecutive_status_errors = 0
        lftp._Lftp__last_command_timed_out = False
        lftp._Lftp__last_status_poll_healthy = True
        lftp._Lftp__base_remote_dir_path = "/remote/default"
        lftp._Lftp__base_local_dir_path = "/local/default"
        lftp._Lftp__path_pairs_by_id = {}
        lftp._Lftp__job_status_parser = MagicMock()
        lftp._Lftp__job_status_parser.parse.return_value = []
        process = MagicMock()
        process.isalive.return_value = True
        process.before = b""
        process.after = b"prompt>"
        process.buffer_type = StringIO
        process._buffer = StringIO()
        process._before = StringIO()
        process.searchwindowsize = None
        process.delaybeforesend = 7
        process.delayafterread = 11
        process.expect.return_value = None
        process.read_nonblocking.side_effect = pexpect.exceptions.TIMEOUT("empty terminal")
        if send_side_effect is not None:
            process.send.side_effect = send_side_effect
        lftp._Lftp__process = process
        return lftp

    def test_status_poll_discards_stale_terminal_prompt_before_sending(self):
        lftp = self._build_status_poll_test_lftp()
        process = lftp._Lftp__process
        process._buffer.write("stale prompt>")
        process._before.write("stale prompt>")
        process.before = ""
        process.read_nonblocking.side_effect = ["background progress", pexpect.exceptions.TIMEOUT("empty")]

        def assert_fresh_boundary(command):
            self.assertEqual("", process._buffer.getvalue())
            self.assertEqual("", process._before.getvalue())
            self.assertIsNone(process.after)
            self.assertEqual("jobs -v\n", command)

        process.send.side_effect = assert_fresh_boundary

        self.assertEqual([], lftp.status())

        process.send.assert_called_once_with("jobs -v\n")
        self.assertTrue(lftp.last_status_poll_healthy)
        self.assertIsNone(lftp.last_status_poll_failure_reason)

        # Pexpect 4.9 repopulates _buffer from _before before searching.  The
        # drain must leave both empty, or the stale prompt reappears here.
        expecter = Expecter(process, searcher_re([re.compile("stale prompt>")]))
        self.assertIsNone(expecter.existing_data())

    def test_status_poll_terminal_backlog_is_unhealthy_and_does_not_send(self):
        lftp = self._build_status_poll_test_lftp()
        process = lftp._Lftp__process
        process._buffer.write("x" * (lftp_mod.STATUS_POLL_TERMINAL_DRAIN_MAX_BYTES + 1))
        process._before.write("x" * (lftp_mod.STATUS_POLL_TERMINAL_DRAIN_MAX_BYTES + 1))

        self.assertEqual([], lftp.status())

        process.send.assert_not_called()
        self.assertFalse(lftp.last_status_poll_healthy)
        self.assertEqual("terminal_backlog", lftp.last_status_poll_failure_reason)
        self.assertEqual(1, len(process._buffer.getvalue()))
        self.assertEqual(1, len(process._before.getvalue()))

        self.assertEqual([], lftp.status())
        process.send.assert_called_once_with("jobs -v\n")
        self.assertTrue(lftp.last_status_poll_healthy)

    def test_status_poll_terminal_backend_error_is_visible_without_sending(self):
        lftp = self._build_status_poll_test_lftp()
        process = lftp._Lftp__process
        process._buffer.write("Login failed:" + "x" * (lftp_mod.STATUS_POLL_TERMINAL_DRAIN_READ_BYTES + 1))
        process._before.write("Login failed:" + "x" * (lftp_mod.STATUS_POLL_TERMINAL_DRAIN_READ_BYTES + 1))

        self.assertEqual([], lftp.status())

        process.send.assert_not_called()
        self.assertFalse(lftp.last_status_poll_healthy)
        self.assertEqual("command_error", lftp.last_status_poll_failure_reason)
        self.assertEqual("Lftp status terminal reported a backend error", lftp._Lftp__pending_error)
        lftp.logger.error.assert_called_once_with("Lftp status terminal reported a backend error")
        with self.assertRaisesRegex(LftpError, "Lftp status terminal reported a backend error"):
            lftp.raise_pending_error()
        self.assertIsNone(lftp.last_transfer_issue)

    def test_status_poll_retains_safe_source_permission_issue(self):
        lftp = self._build_status_poll_test_lftp()
        process = lftp._Lftp__process
        process.read_nonblocking.side_effect = [
            "pget-chunk: Access failed: Perm",
            "ission denied (/private/source.bin)\r\n",
            pexpect.exceptions.TIMEOUT("empty terminal"),
        ]

        self.assertEqual([], lftp.status())
        process.send.assert_not_called()
        self.assertFalse(lftp.last_status_poll_healthy)
        issue = lftp.last_transfer_issue
        self.assertIsNotNone(issue)
        self.assertEqual("source_read_denied", issue.code)
        self.assertNotIn("/private/source.bin", repr(issue))

        process.read_nonblocking.side_effect = pexpect.exceptions.TIMEOUT("empty terminal")
        self.assertEqual([], lftp.status())
        self.assertTrue(lftp.last_status_poll_healthy)
        self.assertEqual(issue, lftp.last_transfer_issue)

    def test_status_poll_terminal_host_key_error_spanning_chunks_does_not_send(self):
        lftp = self._build_status_poll_test_lftp()
        process = lftp._Lftp__process
        process.read_nonblocking.side_effect = [
            "The authenticity of ",
            "host example cannot be established" + "x" * (lftp_mod.STATUS_POLL_TERMINAL_DRAIN_READ_BYTES + 1),
        ]

        self.assertEqual([], lftp.status())

        process.send.assert_not_called()
        self.assertFalse(lftp.last_status_poll_healthy)
        self.assertEqual("command_error", lftp.last_status_poll_failure_reason)
        self.assertEqual("Lftp status terminal reported a backend error", lftp._Lftp__pending_error)

    def test_status_poll_terminal_eof_is_unhealthy_without_sending(self):
        lftp = self._build_status_poll_test_lftp()
        process = lftp._Lftp__process
        process.read_nonblocking.side_effect = pexpect.exceptions.EOF("closed")

        self.assertEqual([], lftp.status())

        process.send.assert_not_called()
        self.assertFalse(lftp.last_status_poll_healthy)
        self.assertEqual("eof", lftp.last_status_poll_failure_reason)

    def test_queue_uses_override_paths(self):
        lftp = self._build_test_lftp()

        lftp.queue("dup", False, remote_base_dir_path="/remote/movies", local_base_dir_path="/local/movies")

        lftp._Lftp__run_command.assert_called_once_with(
            "queue pget -c \"/remote/movies/dup\" -o \"/local/movies/\"",
            require_prompt_ready=False,
            low_latency=True,
        )
        lftp.logger.debug.assert_called_once_with(
            "queue command: %s",
            "queue pget -c \"/remote/movies/dup\" -o \"/local/movies/\""
        )

    def test_queue_command_breadcrumb_is_opt_in_and_opaque(self):
        lftp = self._build_status_poll_test_lftp()
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.command": "debug"}},
        )
        lftp.set_breadcrumb_trace(trace)

        lftp._Lftp__run_command(
            "queue pget -c \"/private/source\" -o \"/private/destination\"",
            require_prompt_ready=False,
            trace_command_kind="pget",
            trace_flow_id="fractional-queue:0123456789abcdef",
            trace_pty_correlation="lftp-pty:0123456789abcdef",
        )

        events = trace.snapshot()["entries"]
        self.assertEqual(["submitted", "prompt_ready"], [event["details"]["phase"] for event in events])
        self.assertEqual(["pget", "pget"], [event["details"]["transfer_kind"] for event in events])
        self.assertTrue(all(event["details"]["process_alive"] for event in events))
        self.assertTrue(all(event["details"]["output_class"] == "empty" for event in events))
        self.assertTrue(all(event["flow_id"] == "fractional-queue:0123456789abcdef" for event in events))
        self.assertNotIn("/private", repr(events))

    def test_pty_queue_breadcrumb_requires_explicit_rule_and_records_no_payload(self):
        lftp = self._build_status_poll_test_lftp()
        trace = BreadcrumbTraceCollector(lambda: True, max_entries=8, policy={"default": "info"})
        lftp.set_breadcrumb_trace(trace)

        lftp._Lftp__run_command(
            "queue pget -c \"/private/source\" -o \"/private/destination\"",
            require_prompt_ready=False,
            trace_command_kind="pget",
            trace_flow_id="fractional-queue:0123456789abcdef",
            trace_pty_correlation="lftp-pty:0123456789abcdef",
        )

        self.assertEqual([], trace.snapshot()["entries"])

    def test_pty_queue_breadcrumb_records_write_and_prompt_boundaries_without_payload(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__process.sendline.return_value = 3
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.pty": "debug"}},
        )
        lftp.set_breadcrumb_trace(trace)

        lftp._Lftp__run_command(
            "queue pget -c \"/private/source\" -o \"/private/destination\"",
            require_prompt_ready=False,
            trace_command_kind="pget",
            trace_flow_id="fractional-queue:0123456789abcdef",
            trace_pty_correlation="lftp-pty:0123456789abcdef",
        )

        events = trace.snapshot()["entries"]
        self.assertEqual(["pre_write", "write", "prompt"], [event["details"]["phase"] for event in events])
        self.assertEqual("sendline", events[1]["details"]["send_mode"])
        self.assertTrue(all(event["details"]["process_alive"] for event in events))
        self.assertNotIn("/private", repr(events))

    def test_pty_queue_breadcrumb_warning_mode_retains_send_failures_without_payload_reads(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__process.sendline.side_effect = pexpect.exceptions.TIMEOUT("synthetic")
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.pty": "warning"}},
        )
        lftp.set_breadcrumb_trace(trace)

        with self.assertRaises(pexpect.exceptions.TIMEOUT):
            lftp._Lftp__run_command(
                "queue pget -c \"/private/source\" -o \"/private/destination\"",
                require_prompt_ready=False, trace_command_kind="pget",
                trace_flow_id="fractional-queue:0123456789abcdef",
                trace_pty_correlation="lftp-pty:0123456789abcdef",
            )

        events = trace.snapshot()["entries"]
        self.assertEqual(["write"], [event["details"]["phase"] for event in events])
        self.assertEqual("send_error", events[0]["details"]["prompt_outcome"])
        self.assertEqual("timeout", events[0]["details"]["exception_family"])
        self.assertNotIn("/private", repr(events))

    def test_pty_queue_breadcrumb_records_os_error_before_reraising(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__process.sendline.side_effect = OSError("synthetic")
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.pty": "warning"}},
        )
        lftp.set_breadcrumb_trace(trace)

        with self.assertRaises(OSError):
            lftp._Lftp__run_command(
                "queue pget -c \"/private/source\" -o \"/private/destination\"",
                require_prompt_ready=False, trace_command_kind="pget",
                trace_pty_correlation="lftp-pty:0123456789abcdef",
            )

        event = trace.snapshot()["entries"][0]
        self.assertEqual("send_error", event["details"]["prompt_outcome"])
        self.assertEqual("os_error", event["details"]["exception_family"])

    def test_pty_setup_failures_preserve_queue_dispatch_without_a_trace_token(self):
        lftp = self._build_test_lftp()
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.pty": "debug"}},
        )
        lftp.set_breadcrumb_trace(trace)

        with patch("lftp.lftp.secrets.token_hex", side_effect=RuntimeError("rng unavailable")):
            lftp.queue("sample.bin", False)

        _, kwargs = lftp._Lftp__run_command.call_args
        self.assertNotIn("trace_pty_correlation", kwargs)

    def test_queue_command_breadcrumb_includes_only_bounded_scale_metrics(self):
        lftp = self._build_status_poll_test_lftp()
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.command": "debug"}},
        )
        lftp.set_breadcrumb_trace(trace)

        lftp.queue(
            "private-directory", True,
            exclude_patterns=["private-glob", "another-private-glob"],
            trace_flow_id="fractional-queue:0123456789abcdef",
        )

        events = trace.snapshot()["entries"]
        self.assertEqual(["2-4", "2-4"], [event["details"]["exclude_count_bucket"] for event in events])
        self.assertEqual([2, 2], [event["details"]["exact_exclusion_count"] for event in events])
        self.assertTrue(all(event["details"]["argument_count_bucket"] == "5-16" for event in events))
        self.assertTrue(all(event["details"]["submission_byte_length_bucket"] != "unknown" for event in events))
        self.assertNotIn("private-directory", repr(events))
        self.assertNotIn("private-glob", repr(events))

    def test_queue_command_breadcrumb_bounds_large_exact_exclusion_scale(self):
        lftp = self._build_status_poll_test_lftp()
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.command": "debug"}},
        )
        lftp.set_breadcrumb_trace(trace)

        lftp.queue(
            "private-directory", True,
            exclude_patterns=[ExactPathExclusion("private-{:04d}.bin".format(index)) for index in range(300)],
            trace_flow_id="fractional-queue:0123456789abcdef",
        )

        events = trace.snapshot()["entries"]
        self.assertTrue(all(event["details"]["exclude_count_bucket"] == "257+" for event in events))
        self.assertTrue(all(event["details"]["exact_exclusion_count"] == 300 for event in events))
        self.assertEqual({"8192-32767"}, {event["details"]["submission_byte_length_bucket"] for event in events})
        self.assertNotIn("private-directory", repr(events))
        self.assertNotIn("private-0000.bin", repr(events))

    def test_queue_command_breadcrumb_handles_unencodable_metric_input(self):
        lftp = self._build_status_poll_test_lftp()
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.command": "debug"}},
        )
        lftp.set_breadcrumb_trace(trace)

        lftp.queue("surrogate-\ud800", True, trace_flow_id="fractional-queue:0123456789abcdef")

        events = trace.snapshot()["entries"]
        self.assertTrue(all(event["details"]["submission_byte_length_bucket"] == "unknown" for event in events))

    def test_status_poll_breadcrumb_is_opt_in_and_joins_the_opaque_poll_token(self):
        lftp = self._build_status_poll_test_lftp()
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.status": "debug"}},
        )
        lftp.set_breadcrumb_trace(trace)

        statuses = lftp.status(trace_poll_correlation="lftp-poll:0123456789abcdef")

        self.assertEqual([], statuses)
        events = trace.snapshot()["entries"]
        self.assertEqual(["submitted", "jobs_read", "prompt_ready", "parse_started", "parse_complete", "health"],
                         [event["details"]["phase"] for event in events])
        self.assertTrue(all(event["corr_id"] == "lftp-poll:0123456789abcdef" for event in events))
        self.assertTrue(all(event["flow_id"] == "lftp-poll:0123456789abcdef" for event in events))
        self.assertTrue(all(event["details"]["read_buffer_byte_length_bucket"] == "0" for event in events))
        self.assertEqual("health", events[-1]["details"]["boundary"])
        self.assertTrue(events[-1]["details"]["healthy"])
        self.assertEqual("not_required", events[0]["details"]["prior_prompt"])
        self.assertTrue(events[0]["details"]["send_admitted"])
        self.assertEqual("unknown", events[0]["details"]["prompt_reached"])
        self.assertTrue(events[1]["details"]["prompt_reached"])
        self.assertEqual("unknown", events[1]["details"]["retained_before"])
        self.assertNotIn("jobs -v", repr(events))

    def test_status_poll_breadcrumb_exposes_independent_boundary_outcomes(self):
        lftp = self._build_status_poll_test_lftp()
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.status": "debug"}},
        )
        lftp.set_breadcrumb_trace(trace)

        lftp.status(trace_poll_correlation="lftp-poll:0123456789abcdef")

        events = trace.snapshot()["entries"]
        self.assertEqual(
            ["send", "read", "prompt", "parse", "parse", "health"],
            [event["details"]["boundary"] for event in events],
        )
        self.assertEqual("healthy", events[-1]["details"]["outcome"])
        self.assertTrue(all(event["corr_id"] == "lftp-poll:0123456789abcdef" for event in events))
        self.assertTrue(all("exception_family" not in event["details"] for event in events))

    def test_status_poll_parser_failure_records_parser_family_and_preserves_result(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__job_status_parser.parse.side_effect = LftpJobStatusParserError("private parser detail")
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.status": "debug"}},
        )
        lftp.set_breadcrumb_trace(trace)

        self.assertIsNone(lftp.status(trace_poll_correlation="lftp-poll:0123456789abcdef"))

        events = trace.snapshot()["entries"]
        parse_error = next(event for event in events if event["details"]["phase"] == "parse_error")
        health = next(event for event in events if event["details"]["phase"] == "health")
        self.assertEqual("parser", parse_error["details"]["exception_family"])
        self.assertFalse(health["details"]["healthy"])
        self.assertNotIn("private parser detail", repr(events))

    def test_status_poll_marks_malformed_known_option_queue_membership_unhealthy(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__job_status_parser = LftpJobStatusParser()
        lftp._Lftp__run_command = MagicMock(return_value=(
            "jobs -v\n"
            "[0] queue (sftp://someone:@localhost)\n"
            "sftp://someone:@localhost/remote\n"
            "Queue is stopped.\n"
            "Commands queued:\n"
            "1. mirror --exclude\n"
            "[2] mirror -c --exclude child /remote/sample /local/staging/ -- 10/20 (50%)\n"
        ))

        self.assertIsNone(lftp.status())

        self.assertFalse(lftp.last_status_poll_healthy)
        self.assertEqual("parser_error", lftp.last_status_poll_failure_reason)

    def test_status_poll_pre_parse_record_is_retrievable_without_an_exit_record(self):
        lftp = self._build_status_poll_test_lftp()
        entered = threading.Event()
        release = threading.Event()

        def wait_for_release(_output):
            entered.set()
            self.assertTrue(release.wait(timeout=1))
            return []

        lftp._Lftp__job_status_parser.parse.side_effect = wait_for_release
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.status": "debug"}},
        )
        lftp.set_breadcrumb_trace(trace)
        stderr = MagicMock()
        stderr.fileno.return_value = 19
        write = MagicMock()
        original_remaining = lftp_mod._PREPARSE_STDERR_REMAINING
        try:
            with tempfile.TemporaryFile() as unrelated, \
                    patch_lftp_os(environ={"SEEDSYNC_LFTP_PREPARSE_STDERR": "1"}, write=write), \
                    patch.object(lftp_mod, "sys", SimpleNamespace(stderr=stderr)), \
                    patch.object(lftp_mod, "select", SimpleNamespace(select=MagicMock(return_value=([], [19], [])))):
                worker = threading.Thread(
                    target=lftp.status,
                    kwargs={"trace_poll_correlation": "lftp-poll:0123456789abcdef"},
                )
                worker.start()
                try:
                    self.assertTrue(entered.wait(timeout=1))
                    os.write(unrelated.fileno(), b"unrelated write")
                    phases = [entry["details"]["phase"] for entry in trace.snapshot()["entries"]]
                    self.assertIn("parse_started", phases)
                    self.assertNotIn("parse_complete", phases)
                    self.assertNotIn("parse_error", phases)
                    self.assertNotIn("health", phases)
                    self.assertNotIn("jobs -v", repr(trace.snapshot()))
                    self.assertIn(
                        b"seedsync_lftp_preparse corr=lftp-poll:0123456789abcdef",
                        write.call_args.args[1],
                    )
                    write.assert_called_once()
                    self.assertEqual(19, write.call_args.args[0])
                    unrelated.seek(0)
                    self.assertEqual(b"unrelated write", unrelated.read())
                finally:
                    release.set()
                    worker.join(timeout=1)
                self.assertFalse(worker.is_alive())
        finally:
            lftp_mod._PREPARSE_STDERR_REMAINING = original_remaining

    def test_status_preparse_stderr_is_explicitly_gated_and_joins_poll_correlation(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__run_command = MagicMock(return_value="one\ntwo\nthree")
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.status": "debug"}},
        )
        lftp.set_breadcrumb_trace(trace)
        stderr = MagicMock()
        stderr.fileno.return_value = 19
        write = MagicMock()
        env = {}
        original_remaining = lftp_mod._PREPARSE_STDERR_REMAINING
        try:
            with patch_lftp_os(environ=env, write=write), \
                    patch.object(lftp_mod, "sys", SimpleNamespace(stderr=stderr)), \
                    patch.object(lftp_mod, "select", SimpleNamespace(select=MagicMock(return_value=([], [19], [])))):
                self.assertEqual([], lftp.status(trace_poll_correlation="lftp-poll:0123456789abcdef"))
                write.assert_not_called()

                env["SEEDSYNC_LFTP_PREPARSE_STDERR"] = "1"
                self.assertEqual([], lftp.status(trace_poll_correlation="lftp-poll:0123456789abcdef"))
        finally:
            lftp_mod._PREPARSE_STDERR_REMAINING = original_remaining

        self.assertEqual(1, write.call_count)
        line = write.call_args.args[1].decode("ascii").strip()
        self.assertRegex(
            line,
            r"^seedsync_lftp_preparse corr=lftp-poll:0123456789abcdef "
            r"phase=parse_started bytes=1-127 lines=2-4 process_alive=1$",
        )
        self.assertNotIn("one", line)

    def test_status_preparse_stderr_requires_status_trace_policy(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__run_command = MagicMock(return_value="private-output")
        lftp.set_breadcrumb_trace(BreadcrumbTraceCollector(lambda: True, max_entries=8, policy={"default": "off"}))
        stderr = MagicMock()
        write = MagicMock()
        original_remaining = lftp_mod._PREPARSE_STDERR_REMAINING
        try:
            with patch_lftp_os(environ={"SEEDSYNC_LFTP_PREPARSE_STDERR": "1"}, write=write), \
                    patch.object(lftp_mod, "sys", SimpleNamespace(stderr=stderr)):
                self.assertEqual([], lftp.status(trace_poll_correlation="lftp-poll:0123456789abcdef"))
                write.assert_not_called()
        finally:
            lftp_mod._PREPARSE_STDERR_REMAINING = original_remaining

    @pytest.mark.timeout(30)  # Six real-PTY cases each exercise one-second response timeouts.
    def test_timed_out_pty_response_is_synchronized_before_next_status(self):
        import pexpect
        import sys
        emitter_source = r'''import json, sys, time
prompt = "lftp probe@fixture.invalid:~> "
def output(value):
    sys.stdout.write(value); sys.stdout.flush()
def event(name, seq):
    with open(sys.argv[2], "a", encoding="utf-8") as stream:
        stream.write(json.dumps({"event": name, "seq": seq, "time_ns": str(time.monotonic_ns())}) + "\n")
output(prompt)
seq = 0
for command in sys.stdin:
    if command.strip() != "jobs -v":
        output(prompt); continue
    seq += 1
    event("received", seq)
    if seq == 1:
        output("x" * 32768); time.sleep(1.2)
    elif seq == 2:
        time.sleep(1.2 if sys.argv[1] == "successive_timeout" else 0.1)
        output("jobs -v\n[0] queue (sftp://probe@fixture.invalid)\nsftp://probe@fixture.invalid/remote\nQueue is running.\n[1] mirror -c /remote/bundle /local/staging/ -- 10/20 (50%)\n")
    output(prompt)
    event("prompt_flushed", seq)
'''
        real_spawn = pexpect.spawn
        for scenario in ("successive_timeout", "running_recovery"):
            for mode in ("disabled", "enabled", "fault"):
                with self.subTest(scenario=scenario, diagnostics=mode), tempfile.TemporaryDirectory() as directory:
                    emitter = Path(directory, "pty_response_emitter.py")
                    emitter.write_text(emitter_source, encoding="utf-8")
                    events_path = Path(directory, "events.jsonl")
                    def spawn(_filename, _args, **kwargs):
                        return real_spawn(sys.executable, [str(emitter), scenario, str(events_path)], **kwargs)
                    with patch.object(lftp_mod.pexpect, "spawn", side_effect=spawn):
                        backend = Lftp("fixture.invalid", 22, "probe", None)
                    backend._Lftp__status_poll_needs_connection_grace = False
                    trace = BreadcrumbTraceCollector(lambda: True, max_entries=128,
                        policy={"default": "off" if mode == "disabled" else "debug"})
                    backend.set_breadcrumb_trace(trace)
                    if mode == "fault":
                        trace.record = MagicMock(side_effect=RuntimeError("synthetic diagnostic failure"))
                    try:
                        self.assertEqual([], backend.status("lftp-poll:0000000000000001"))
                        self.assertFalse(backend.last_status_poll_healthy)
                        self.assertEqual("timeout", backend.last_status_poll_failure_reason)
                        second = backend.status("lftp-poll:0000000000000002")
                        if scenario == "successive_timeout":
                            self.assertEqual([], second)
                            self.assertFalse(backend.last_status_poll_healthy)
                            self.assertEqual("timeout", backend.last_status_poll_failure_reason)
                        else:
                            self.assertEqual([LftpJobStatus.State.RUNNING], [item.state for item in second])
                            self.assertTrue(backend.last_status_poll_healthy)
                        self.assertEqual([], backend.status("lftp-poll:0000000000000003"))
                        self.assertTrue(backend.last_status_poll_healthy)
                        self.assertEqual("blank_empty", backend.last_status_parse_outcome)
                        events = [json.loads(line) for line in events_path.read_text().splitlines()]
                        received = [row for row in events if row["event"] == "received"]
                        flushed = [row for row in events if row["event"] == "prompt_flushed"]
                        self.assertEqual([1, 2, 3], [row["seq"] for row in received])
                        self.assertGreaterEqual(int(received[1]["time_ns"]), int(flushed[0]["time_ns"]))
                        self.assertGreaterEqual(int(received[2]["time_ns"]), int(flushed[1]["time_ns"]))
                        if mode == "fault":
                            self.assertTrue(trace.record.called)
                    finally:
                        backend.force_close()
                        trace.close()

    @pytest.mark.timeout(30)  # Nine real-PTY cases retain their production timeout budgets.
    def test_late_predecessor_errors_reject_send_without_fresh_membership(self):
        import pexpect
        import sys
        emitter_source = r'''import sys, time
prompt = "lftp probe@fixture.invalid:~> "
def output(value):
    sys.stdout.write(value); sys.stdout.flush()
output(prompt)
seq = 0
for command in sys.stdin:
    if command.strip() != "jobs -v":
        output(prompt); continue
    seq += 1
    with open(sys.argv[2], "a", encoding="utf-8") as stream:
        stream.write(str(seq) + "\n")
    if seq == 1:
        output("x" * 32768); time.sleep(1.2)
        output("Login failed: synthetic-private-detail\n" if sys.argv[1] == "backend" else
            "Are you sure you want to continue connecting (yes/no)?\n")
        if sys.argv[1] == "hostkey_timeout":
            continue
    output(prompt)
'''
        real_spawn = pexpect.spawn
        for scenario, mode in ((scenario, mode)
                for scenario in ("backend", "hostkey_prompt", "hostkey_timeout")
                for mode in ("disabled", "enabled", "fault")):
            with self.subTest(scenario=scenario, diagnostics=mode), tempfile.TemporaryDirectory() as directory:
                emitter = Path(directory, "pty_error_emitter.py")
                emitter.write_text(emitter_source, encoding="utf-8")
                commands = Path(directory, "commands.txt")
                def spawn(_filename, _args, **kwargs):
                    return real_spawn(sys.executable, [str(emitter), scenario, str(commands)], **kwargs)
                with patch.object(lftp_mod.pexpect, "spawn", side_effect=spawn):
                    backend = Lftp("fixture.invalid", 22, "probe", None)
                backend._Lftp__status_poll_needs_connection_grace = False
                trace = BreadcrumbTraceCollector(lambda: True, max_entries=128,
                    policy={"default": "off" if mode == "disabled" else "debug"})
                backend.set_breadcrumb_trace(trace)
                if mode == "fault":
                    trace.record = MagicMock(side_effect=RuntimeError("synthetic diagnostic failure"))
                try:
                    self.assertEqual([], backend.status("lftp-poll:0000000000000001"))
                    self.assertFalse(backend.last_status_poll_healthy)
                    self.assertEqual("timeout", backend.last_status_poll_failure_reason)
                    self.assertEqual([], backend.status("lftp-poll:0000000000000002"))
                    self.assertFalse(backend.last_status_poll_healthy)
                    self.assertEqual("command_error", backend.last_status_poll_failure_reason)
                    self.assertEqual("1\n", commands.read_text())
                    self.assertEqual(scenario == "hostkey_timeout", backend._Lftp__response_pending)
                    self.assertEqual("Lftp status terminal reported a backend error", backend._Lftp__pending_error)
                    with self.assertRaisesRegex(LftpError, "^Lftp status terminal reported a backend error$"):
                        backend.raise_pending_error()
                    if mode == "fault":
                        self.assertTrue(trace.record.called)
                    elif mode == "enabled":
                        self.assertTrue(trace.snapshot()["entries"])
                finally:
                    backend.force_close()
                    trace.close()

    def test_response_synchronization_and_new_status_share_original_budget(self):
        from tests.unittests.test_lftp.test_lftp_status_diagnostics import TestLftpStatusDiagnostics
        import pexpect
        backend = TestLftpStatusDiagnostics()._build_lftp()
        backend._Lftp__response_pending = True
        backend._Lftp__process.expect.side_effect = [None, pexpect.exceptions.TIMEOUT("new response")]
        with patch("lftp.lftp.time.monotonic", side_effect=[0.0, 0.75, 0.75, 1.0]):
            self.assertEqual([], backend.status())
        self.assertFalse(backend.last_status_poll_healthy)
        self.assertTrue(backend._Lftp__response_pending)
        backend._Lftp__process.send.assert_called_once_with("jobs -v\n")
        self.assertEqual(2, backend._Lftp__process.expect.call_count)

    def test_owned_response_synchronization_recovers_commands_and_reports_eof(self):
        from tests.unittests.test_lftp.test_lftp_status_diagnostics import TestLftpStatusDiagnostics
        import pexpect
        for operation in ("queue", "stop"):
            with self.subTest(operation=operation):
                backend = TestLftpStatusDiagnostics()._build_lftp()
                backend._Lftp__response_pending = True
                if operation == "queue":
                    backend.queue("sample.bin", False, allow_resume=False)
                else:
                    backend.kill_all()
                self.assertEqual(1 if operation == "queue" else 2,
                    backend._Lftp__process.sendline.call_count)
                self.assertFalse(backend._Lftp__response_pending)
        backend = TestLftpStatusDiagnostics()._build_lftp()
        backend._Lftp__response_pending = True
        backend._Lftp__process.expect.side_effect = pexpect.exceptions.EOF("closed response owner")
        self.assertEqual([], backend.status())
        self.assertFalse(backend.last_status_poll_healthy)
        self.assertEqual("eof", backend.last_status_poll_failure_reason)
        backend._Lftp__process.send.assert_not_called()
        backend._Lftp__job_status_parser.parse.assert_not_called()

    def test_queue_and_stop_do_not_send_while_previous_response_is_unresolved(self):
        from tests.unittests.test_lftp.test_lftp_status_diagnostics import TestLftpStatusDiagnostics
        import pexpect
        for operation in ("queue", "stop"):
            with self.subTest(operation=operation):
                backend = TestLftpStatusDiagnostics()._build_lftp()
                backend._Lftp__response_pending = True
                backend._Lftp__process.expect.side_effect = pexpect.exceptions.TIMEOUT("owned response")
                with self.assertRaises(LftpError):
                    if operation == "queue":
                        backend.queue("sample.bin", False, allow_resume=False)
                    else:
                        backend.kill_all()
                backend._Lftp__process.send.assert_not_called()
                backend._Lftp__process.sendline.assert_not_called()
                self.assertTrue(backend._Lftp__response_pending)

    def test_private_status_later_timeout_is_captured_after_connection_anomaly(self):
        from tests.unittests.test_lftp.test_lftp_status_diagnostics import TestLftpStatusDiagnostics
        import pexpect
        trace = BreadcrumbTraceCollector(lambda: True, max_entries=64,
            policy={"default": "off", "rules": {"transfer.lftp.status": "debug"}})
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ,
                {"SEEDSYNC_LFTP_PRIVATE_STATUS_FRAME_CAPTURE_DIR": directory}, clear=True), \
                patch.object(lftp_mod, "_PRIVATE_STATUS_FRAME_CAPTURE_REMAINING", 6):
            backend = self._build_status_poll_test_lftp()
            backend._Lftp__job_status_parser = LftpJobStatusParser()
            backend._Lftp__run_command = MagicMock(return_value="jobs -v\nConnecting...\n")
            backend.set_breadcrumb_trace(trace)
            self.assertEqual([], backend.status("lftp-poll:0000000000000001"))
            timeout = TestLftpStatusDiagnostics()._build_lftp()
            timeout.set_breadcrumb_trace(trace)
            timeout._Lftp__process.before = "synthetic-timeout-tail"
            timeout._Lftp__process.expect.side_effect = pexpect.exceptions.TIMEOUT("timeout")
            with patch("lftp.lftp.time.monotonic", side_effect=[0.0, 2.0]):
                self.assertEqual([], timeout.status("lftp-poll:0000000000000002"))
            self.assertFalse(timeout.last_status_poll_healthy)
            self.assertEqual("timeout", timeout.last_status_poll_failure_reason)
            manifests = [json.loads(path.read_text()) for path in Path(directory).glob("*/manifest.json")]
            self.assertEqual(2, len(manifests))
            by_correlation = {m["correlation"]: m for m in manifests}
            self.assertEqual("primary", by_correlation["lftp-poll:0000000000000001"]["input_phase"])
            self.assertEqual("timeout_tail", by_correlation["lftp-poll:0000000000000002"]["input_phase"])
            self.assertEqual(4, lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING)

    def test_private_status_anomaly_budget_reserves_roles_and_relations_match_predecessor(self):
        trace = BreadcrumbTraceCollector(lambda: True, max_entries=64,
            policy={"default": "off", "rules": {"transfer.lftp.status": "debug"}})
        job = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "sample.bin", "")
        correlations = ["lftp-poll:{:016x}".format(i) for i in range(8)]
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ,
                {"SEEDSYNC_LFTP_PRIVATE_STATUS_FRAME_CAPTURE_DIR": directory}, clear=True), \
                patch.object(lftp_mod, "_PRIVATE_STATUS_FRAME_CAPTURE_REMAINING", 6):
            def capture(index, healthy=False):
                return lftp_mod._lftp_private_status_frame_capture(correlations[index], "x" * (70 * 1024), True, trace,
                    {"command_timed_out": not healthy}, parsed_statuses=[job] if healthy else [],
                    parse_outcome="complete_success" if healthy else "partial_queue", poll_healthy=healthy)
            self.assertTrue(capture(0))  # Early connection anomaly.
            self.assertFalse(capture(0))
            self.assertTrue(capture(1))  # Later, distinct timeout remains captureable.
            self.assertTrue(capture(2))
            self.assertTrue(capture(3))
            self.assertFalse(capture(4))
            self.assertEqual(2, lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING)
            self.assertTrue(capture(5, True))
            self.assertTrue(capture(6, True))
            self.assertFalse(capture(7, True))
            directories = list(Path(directory).iterdir())
            self.assertEqual(6, len(directories))
            self.assertEqual(384 * 1024, sum((p / "frame.bin").stat().st_size for p in directories))
            self.assertEqual(4, len(lftp_mod._PRIVATE_STATUS_FRAME_ANOMALY_PATHS))
            first = Path(lftp_mod._PRIVATE_STATUS_FRAME_ANOMALY_PATHS[correlations[0]])
            later = Path(lftp_mod._PRIVATE_STATUS_FRAME_ANOMALY_PATHS[correlations[1]])
            self.assertEqual("captured", lftp_mod._lftp_private_status_relation_capture(correlations[1], correlations[7], 1, {}, True, trace))
            self.assertFalse((first / "relation.json").exists())
            relation = json.loads((later / "relation.json").read_text())
            self.assertEqual(correlations[1], relation["predecessor_correlation"])
            self.assertEqual(correlations[7], relation["current_correlation"])
            self.assertEqual("unavailable", lftp_mod._lftp_private_status_relation_capture(correlations[4], correlations[7], 1, {}, True, trace))
            self.assertEqual("exhausted", lftp_mod._lftp_private_status_relation_capture(correlations[1], correlations[7], 1, {}, True, trace))
            self.assertEqual(0, lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING)

    def test_private_status_failed_attempts_bound_retained_partial_writes(self):
        trace = BreadcrumbTraceCollector(lambda: True, max_entries=64,
            policy={"default": "off", "rules": {"transfer.lftp.status": "debug"}})
        job = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "sample.bin", "")
        original_write = os.write
        calls = 0
        def partial_failure(fd, data):
            nonlocal calls
            calls += 1
            if calls % 2 == 0: raise OSError("synthetic partial write failure")
            return original_write(fd, data[:16])
        with tempfile.TemporaryDirectory() as directory, \
                patch_lftp_os(environ={"SEEDSYNC_LFTP_PRIVATE_STATUS_FRAME_CAPTURE_DIR": directory},
                              write=partial_failure), \
                patch.object(lftp_mod, "_PRIVATE_STATUS_FRAME_CAPTURE_REMAINING", 6):
            for index in range(20):
                healthy = index in (0, 6)
                self.assertFalse(lftp_mod._lftp_private_status_frame_capture(
                    "lftp-poll:{:016x}".format(index), "x" * (70 * 1024), True, trace, {},
                    parsed_statuses=[job] if healthy else [], poll_healthy=healthy))
            self.assertEqual(0, lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING)
            self.assertEqual(6, len(list(Path(directory).iterdir())))
            self.assertEqual(96, sum(path.stat().st_size for path in Path(directory).glob("*/frame.bin")))
            self.assertEqual({}, lftp_mod._PRIVATE_STATUS_FRAME_ANOMALY_PATHS)
            self.assertEqual("unavailable", lftp_mod._lftp_private_status_relation_capture(
                "lftp-poll:0000000000000001", "lftp-poll:0000000000000007", 1, {}, True, trace))

    def test_private_status_transition_budget_and_exact_input_identity(self):
        healthy = ("jobs -v\n[0] queue (sftp://user@example.invalid)\n"
                   "sftp://user@example.invalid/remote\nQueue is running.\nCommands queued:\n"
                   "1. pget -c /remote/sample.bin -o /local/sample.bin\n")
        partial = "jobs -v\n[0] queue (sftp://user@example.invalid)\nsftp://user@example.invalid/remote\n"
        trace = BreadcrumbTraceCollector(lambda: True, max_entries=128,
            policy={"default": "off", "rules": {"transfer.lftp.status": "debug"}})
        backend = self._build_status_poll_test_lftp()
        backend._Lftp__job_status_parser = LftpJobStatusParser()
        backend.set_breadcrumb_trace(trace)
        with tempfile.TemporaryDirectory() as capture_dir, patch.dict(os.environ,
                {"SEEDSYNC_LFTP_PRIVATE_STATUS_FRAME_CAPTURE_DIR": capture_dir}, clear=True), \
                patch.object(lftp_mod, "_PRIVATE_STATUS_FRAME_CAPTURE_REMAINING", 3):
            for index, output in enumerate([healthy] * 5 + [partial, "jobs -v\n", healthy]):
                backend._Lftp__run_command = MagicMock(return_value=output)
                statuses = backend.status(trace_poll_correlation="lftp-poll:{:016x}".format(index))
                self.assertEqual(index != 5, backend.last_status_poll_healthy)
                self.assertEqual(bool(output == healthy), bool(statuses))
            manifests = [json.loads((d / "manifest.json").read_text()) for d in Path(capture_dir).iterdir()]
            self.assertEqual({"healthy_nonempty", "anomaly", "recovery"}, {m["capture_role"] for m in manifests})
            self.assertEqual(0, lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING)
            by_role = {m["capture_role"]: m for m in manifests}
            self.assertEqual("partial_queue", by_role["anomaly"]["parse_outcome"])
            self.assertEqual("blank_empty", by_role["recovery"]["parse_outcome"])
            for m in manifests:
                self.assertEqual("primary", m["input_phase"])
                self.assertEqual(str(os.getpid()), m["producer"]["pid"])
                self.assertEqual(hashlib.sha256(Path(lftp_mod.__file__).read_bytes()).hexdigest(), m["producer"]["lftp_source_sha256"])
                self.assertTrue(m["producer"]["start_ticks"].isdigit())
                self.assertTrue(m["wall_time_ns"].isdigit() and m["monotonic_time_ns"].isdigit())
                self.assertNotIn("example.invalid", json.dumps(m))

        with tempfile.TemporaryDirectory() as capture_dir, patch.dict(os.environ,
                {"SEEDSYNC_LFTP_PRIVATE_STATUS_FRAME_CAPTURE_DIR": capture_dir}, clear=True), \
                patch.object(lftp_mod, "_PRIVATE_STATUS_FRAME_CAPTURE_ROLES", set()), \
                        patch.object(lftp_mod, "_PRIVATE_STATUS_FRAME_ANOMALY_ATTEMPTS", set()), \
                        patch.object(lftp_mod, "_PRIVATE_STATUS_FRAME_ANOMALY_PATHS", {}), \
                patch.object(lftp_mod, "_PRIVATE_STATUS_FRAME_CAPTURE_REMAINING", 3):
            for index, (output, remaining) in enumerate(((healthy, 2), ("jobs -v\n", 1), ("jobs -v\n", 1), (healthy, 0))):
                backend._Lftp__run_command = MagicMock(return_value=output)
                backend.status(trace_poll_correlation="lftp-poll:{:016x}".format(101 if index == 2 else index + 100))
                self.assertEqual(remaining, lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING)
            manifests = [json.loads((d / "manifest.json").read_text()) for d in Path(capture_dir).iterdir()]
            self.assertEqual(3, len(manifests))
            recovery = next(m for m in manifests if m["capture_role"] == "recovery")
            self.assertEqual("complete_success", recovery["parse_outcome"])

    def test_private_status_capture_three_modes_preserve_primary_and_grace_authority(self):
        partial = "jobs -v\n[0] queue (sftp://user@example.invalid)\nsftp://user@example.invalid/remote\n"
        for grace in (False, True):
            for mode in ("disabled", "enabled", "fault"):
                with self.subTest(grace=grace, mode=mode), tempfile.TemporaryDirectory() as capture_dir, \
                        patch.object(lftp_mod, "_PRIVATE_STATUS_FRAME_CAPTURE_ROLES", set()), \
                        patch.object(lftp_mod, "_PRIVATE_STATUS_FRAME_ANOMALY_ATTEMPTS", set()), \
                        patch.object(lftp_mod, "_PRIVATE_STATUS_FRAME_ANOMALY_PATHS", {}), \
                        patch.object(lftp_mod, "_PRIVATE_STATUS_FRAME_CAPTURE_REMAINING", 3):
                    backend = self._build_status_poll_test_lftp()
                    backend._Lftp__job_status_parser = LftpJobStatusParser()
                    backend._Lftp__status_poll_needs_connection_grace = grace
                    backend._Lftp__run_command = MagicMock(side_effect=["jobs -v\n", partial] if grace else [partial])
                    backend.set_breadcrumb_trace(BreadcrumbTraceCollector(lambda: True, max_entries=64,
                        policy={"default": "off", "rules": {"transfer.lftp.status": "debug"}}))
                    env = {"SEEDSYNC_LFTP_PRIVATE_STATUS_FRAME_CAPTURE_DIR": capture_dir} if mode != "disabled" else {}
                    mkdir = MagicMock(side_effect=OSError("synthetic capture failure")) if mode == "fault" else os.mkdir
                    with patch_lftp_os(environ=env, mkdir=mkdir):
                        self.assertEqual([], backend.status(trace_poll_correlation="lftp-poll:0123456789abcdef"))
                    self.assertFalse(backend.last_status_poll_healthy)
                    self.assertEqual("partial_queue", backend.last_status_parse_outcome)
                    self.assertEqual("unhealthy_snapshot", backend.last_status_poll_failure_reason)
                    directories = list(Path(capture_dir).iterdir())
                    self.assertEqual(1 if mode == "enabled" else 0, len(directories))
                    if directories:
                        m = json.loads((directories[0] / "manifest.json").read_text())
                        self.assertEqual("connection_grace" if grace else "primary", m["input_phase"])
                        self.assertEqual(partial.encode(), (directories[0] / "frame.bin").read_bytes())

    def test_private_status_frame_capture_is_disabled_before_any_file_io(self):
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.status": "debug"}},
        )
        open_file = MagicMock()
        with patch_lftp_os(environ={}, open=open_file):
            lftp_mod._lftp_private_status_frame_capture(
                "lftp-poll:0123456789abcdef", "private status output", True, trace, {},
            )
        open_file.assert_not_called()

    def test_private_status_frame_capture_writes_capped_atomic_private_pair(self):
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.status": "debug"}},
        )
        original_remaining = lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING
        statuses = [
            LftpJobStatus(
                job_id=job_id, job_type=LftpJobStatus.Type.PGET,
                state=LftpJobStatus.State.RUNNING, name="private-job-name", flags="-c",
            )
            for job_id in range(1, lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_MAX_JOB_REFS + 2)
        ]
        output = "private-status-" + ("x" * lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_MAX_BYTES)
        try:
            with tempfile.TemporaryDirectory() as capture_dir, \
                    patch.dict(os.environ, {
                        "SEEDSYNC_LFTP_PRIVATE_STATUS_FRAME_CAPTURE_DIR": capture_dir,
                    }, clear=True):
                lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING = 1
                lftp_mod._lftp_private_status_frame_capture(
                    "lftp-poll:0123456789abcdef", output, True, trace,
                    {"pexpect_version": "test", "before_byte_count": 1,
                     "after_byte_count": 2, "buffer_byte_count": 3},
                    parsed_statuses=statuses, parse_outcome="complete_success", poll_healthy=True,
                )
                captures = list(Path(capture_dir).iterdir())
                self.assertEqual(1, len(captures))
                self.assertTrue(captures[0].is_dir())
                raw_path = captures[0] / "frame.bin"
                manifest_path = captures[0] / "manifest.json"
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                self.assertEqual(lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_MAX_BYTES, raw_path.stat().st_size)
                self.assertEqual(len(output.encode("utf-8")), manifest["original_byte_count"])
                self.assertTrue(manifest["truncated"])
                self.assertEqual(hashlib.sha256(output.encode("utf-8")).hexdigest(), manifest["sha256"])
                self.assertEqual("test", manifest["boundary"]["pexpect_version"])
                self.assertEqual("complete_success", manifest["parse_outcome"])
                self.assertTrue(manifest["poll_healthy"])
                self.assertEqual("17-64", manifest["status_count_bucket"])
                self.assertEqual(lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_MAX_JOB_REFS, len(manifest["job_refs"]))
                self.assertTrue(manifest["job_refs_omitted"])
                self.assertTrue(all(
                    re.fullmatch(r"lftp-job:[0-9a-f]{16}", row["job_correlation"])
                    for row in manifest["job_refs"]
                ))
                self.assertTrue(all(row["job_type"] == "pget" for row in manifest["job_refs"]))
                self.assertTrue(all(row["job_state"] == "running" for row in manifest["job_refs"]))
                self.assertNotIn("private-job-name", json.dumps(manifest))
                if os.name != "nt":
                    self.assertEqual(0o600, stat.S_IMODE(raw_path.stat().st_mode))
                    self.assertEqual(0o600, stat.S_IMODE(manifest_path.stat().st_mode))
        finally:
            lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING = original_remaining

    def test_status_captures_private_frame_on_parser_failure_before_error_reporting(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__run_command = MagicMock(return_value="private status output")
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.status": "debug"}},
        )
        lftp.set_breadcrumb_trace(trace)

        with patch("lftp.lftp._lftp_private_status_frame_capture") as capture:
            def fail_after_capture(output):
                self.assertEqual("private status output", output)
                capture.assert_not_called()
                raise LftpJobStatusParserError("test failure")

            lftp._Lftp__job_status_parser.parse.side_effect = fail_after_capture
            self.assertIsNone(lftp.status(trace_poll_correlation="lftp-poll:0123456789abcdef"))

        self.assertEqual("lftp-poll:0123456789abcdef", capture.call_args.args[0])
        self.assertEqual("private status output", capture.call_args.args[1])

    def test_status_success_does_not_consume_private_frame_capture(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__job_status_parser = LftpJobStatusParser()
        lftp._Lftp__run_command = MagicMock(return_value=(
            "jobs -v\n"
            "[0] queue (sftp://private-user@private-host)\n"
            "sftp://private-user@private-host/remote\n"
            "Queue is running.\n"
            "Commands queued:\n"
            "1. pget -c /remote/sample.bin -o /local/sample.bin\n"
        ))
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.status": "debug"}},
        )
        lftp.set_breadcrumb_trace(trace)

        with patch.dict(os.environ, {}, clear=True), \
                patch("lftp.lftp._lftp_private_status_frame_capture") as capture, \
                patch("lftp.lftp._lftp_private_status_frame_job_facts") as facts:
            statuses = lftp.status(trace_poll_correlation="lftp-poll:0123456789abcdef")
        self.assertTrue(statuses)
        self.assertTrue(lftp.last_status_poll_healthy)
        capture.assert_not_called()
        facts.assert_not_called()

    def test_empty_healthy_status_does_not_consume_private_frame_capture(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__job_status_parser = LftpJobStatusParser()
        lftp._Lftp__run_command = MagicMock(return_value="")
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.status": "debug"}},
        )
        lftp.set_breadcrumb_trace(trace)
        original_remaining = lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING
        try:
            with tempfile.TemporaryDirectory() as capture_dir, \
                    patch.dict(os.environ, {
                        "SEEDSYNC_LFTP_PRIVATE_STATUS_FRAME_CAPTURE_DIR": capture_dir,
                    }, clear=True):
                lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING = 3
                statuses = lftp.status(trace_poll_correlation="lftp-poll:0123456789abcdef")
                self.assertEqual([], statuses)
                self.assertTrue(lftp.last_status_poll_healthy)
                self.assertEqual("blank_empty", lftp.last_status_parse_outcome)
                self.assertEqual([], list(Path(capture_dir).iterdir()))
                self.assertEqual(3, lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING)
        finally:
            lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING = original_remaining

    def test_partial_queue_prefix_is_returned_without_authoritative_health(self):
        prefix = LftpJobStatus(2, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "sample.bin", "")
        for grace in (False, True):
            with self.subTest(grace=grace):
                lftp = self._build_status_poll_test_lftp()
                parser = LftpJobStatusParser()
                lftp._Lftp__job_status_parser = parser
                lftp._Lftp__run_command = MagicMock(return_value="synthetic frame")
                lftp._Lftp__status_poll_needs_connection_grace = grace
                def parse(_output):
                    parser._LftpJobStatusParser__last_parse_outcome = "partial_queue"
                    return [] if grace and parser.parse.call_count == 1 else [prefix]
                with patch.object(parser, "parse", side_effect=parse):
                    self.assertEqual([prefix], lftp.status())
                self.assertFalse(lftp.last_status_poll_healthy)
                self.assertEqual("unhealthy_snapshot", lftp.last_status_poll_failure_reason)
                self.assertEqual("partial_queue", lftp.last_status_parse_outcome)

    def test_complete_blank_poll_after_partial_queue_restores_idle_authority(self):
        for grace in (False, True):
            with self.subTest(grace=grace):
                lftp = self._build_status_poll_test_lftp()
                lftp._Lftp__job_status_parser = LftpJobStatusParser()
                lftp._Lftp__status_poll_needs_connection_grace = grace
                lftp._Lftp__run_command = MagicMock(return_value=(
                    "jobs -v\n[0] queue (sftp://user@example.invalid)\nsftp://user@example.invalid/remote\n"))
                self.assertEqual([], lftp.status())
                self.assertFalse(lftp.last_status_poll_healthy)
                lftp._Lftp__run_command = MagicMock(return_value="jobs -v\n")
                self.assertEqual([], lftp.status())
                self.assertTrue(lftp.last_status_poll_healthy)
                self.assertEqual("blank_empty", lftp.last_status_parse_outcome)
                self.assertIsNone(lftp.last_status_poll_failure_reason)

    def test_partial_queue_empty_status_captures_first_anomaly(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__job_status_parser = LftpJobStatusParser()
        lftp._Lftp__run_command = MagicMock(return_value=(
            "jobs -v\n"
            "[0] queue (sftp://someone:@localhost)\n"
            "sftp://someone:@localhost/remote\n"
        ))
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=16,
            policy={"default": "off", "rules": {"transfer.lftp.status": "debug"}},
        )
        lftp.set_breadcrumb_trace(trace)
        original_remaining = lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING
        try:
            with tempfile.TemporaryDirectory() as capture_dir, \
                    patch.dict(os.environ, {
                        "SEEDSYNC_LFTP_PRIVATE_STATUS_FRAME_CAPTURE_DIR": capture_dir,
                    }, clear=True):
                lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING = 3
                statuses = lftp.status(trace_poll_correlation="lftp-poll:0123456789abcdef")
                self.assertEqual([], statuses)
                self.assertFalse(lftp.last_status_poll_healthy)
                self.assertEqual("unhealthy_snapshot", lftp.last_status_poll_failure_reason)
                self.assertEqual("partial_queue", lftp.last_status_parse_outcome)
                self.assertEqual(1, len(list(Path(capture_dir).iterdir())))
                self.assertEqual(2, lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING)
        finally:
            lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING = original_remaining

    def test_healthy_status_frame_capture_joins_actual_parser_jobs_to_pair_annotations(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__job_status_parser = LftpJobStatusParser()
        lftp._Lftp__run_command = MagicMock(return_value=(
            "jobs -v\n"
            "[0] queue (sftp://private-user@private-host)\n"
            "sftp://private-user@private-host/remote\n"
            "Queue is running.\n"
            "Commands queued:\n"
            "1. pget -c /remote/sample.bin -o /local/sample.bin\n"
        ))
        lftp._Lftp__path_pairs_by_id = {
            "private-pair-id": {
                "remote_path": "/remote", "local_path": "/local", "name": "Private Pair",
            },
        }
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=32,
            policy={
                "default": "off",
                "rules": {"transfer.lftp.status": "debug", "transfer.lftp": "info"},
            },
        )
        lftp.set_breadcrumb_trace(trace)
        original_remaining = lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING
        try:
            with tempfile.TemporaryDirectory() as capture_dir, \
                    patch.dict(os.environ, {
                        "SEEDSYNC_LFTP_PRIVATE_STATUS_FRAME_CAPTURE_DIR": capture_dir,
                    }, clear=True):
                lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING = 3
                statuses = lftp.status(trace_poll_correlation="lftp-poll:0123456789abcdef")
                self.assertTrue(statuses)
                self.assertTrue(lftp.last_status_poll_healthy)
                self.assertEqual("complete_success", lftp.last_status_parse_outcome)

                captures = list(Path(capture_dir).iterdir())
                self.assertEqual(1, len(captures))
                manifest_path = captures[0] / "manifest.json"
                frame_path = captures[0] / "frame.bin"
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                self.assertEqual("lftp-poll:0123456789abcdef", manifest["correlation"])
                self.assertEqual("complete_success", manifest["parse_outcome"])
                self.assertIs(manifest["poll_healthy"], True)
                self.assertFalse(manifest["job_refs_omitted"])
                self.assertGreaterEqual(len(manifest["job_refs"]), 1)
                self.assertEqual("pget", manifest["job_refs"][0]["job_type"])
                self.assertEqual("queued", manifest["job_refs"][0]["job_state"])
                self.assertLessEqual(frame_path.stat().st_size, lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_MAX_BYTES)
                self.assertIn(b"private-user@private-host", frame_path.read_bytes())

                annotations = [
                    entry for entry in trace.snapshot()["entries"]
                    if entry["message"] == "lftp_path_pair_annotation"
                ]
                self.assertTrue(annotations)
                captured_refs = {
                    row["job_correlation"] for row in manifest["job_refs"]
                    if row["job_correlation"] != "unknown"
                }
                annotation_refs = {entry["corr_id"] for entry in annotations}
                self.assertTrue(captured_refs.intersection(annotation_refs))
                self.assertNotIn("private-user", json.dumps(manifest))
                self.assertNotIn("private-host", json.dumps(manifest))
                self.assertNotIn("/remote", json.dumps(manifest))
                self.assertNotIn("Private Pair", json.dumps(manifest))
                self.assertTrue(all(
                    row["job_type"] in {"get", "mirror", "pget"} and
                    row["job_state"] in {"queued", "running"}
                    for row in manifest["job_refs"]
                ))
        finally:
            lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING = original_remaining

    def test_healthy_status_frame_capture_io_failure_preserves_status_result(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__job_status_parser = LftpJobStatusParser()
        lftp._Lftp__run_command = MagicMock(return_value=(
            "jobs -v\n"
            "[0] queue (sftp://someone:@localhost)\n"
            "sftp://someone:@localhost/remote\n"
            "Queue is running.\n"
            "[1] mirror -c /remote/sample-directory /local/staging/ -- 10/20 (50%)\n"
        ))
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=16,
            policy={"default": "off", "rules": {"transfer.lftp.status": "debug"}},
        )
        lftp.set_breadcrumb_trace(trace)
        original_remaining = lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING
        try:
            with tempfile.TemporaryDirectory() as capture_dir, \
                    patch_lftp_os(environ={"SEEDSYNC_LFTP_PRIVATE_STATUS_FRAME_CAPTURE_DIR": capture_dir},
                                  mkdir=MagicMock(side_effect=OSError("private capture unavailable"))):
                lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING = 3
                statuses = lftp.status(trace_poll_correlation="lftp-poll:0123456789abcdef")
                self.assertTrue(statuses)
                self.assertTrue(lftp.last_status_poll_healthy)
                self.assertEqual("complete_success", lftp.last_status_parse_outcome)
                self.assertEqual([], list(Path(capture_dir).iterdir()))
        finally:
            lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING = original_remaining

    def test_connection_grace_status_frame_capture_records_both_healthy_parse_boundaries(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__job_status_parser = LftpJobStatusParser()
        output = (
            "jobs -v\n"
            "[0] queue (sftp://someone:@localhost)\n"
            "sftp://someone:@localhost/remote\n"
            "Queue is running.\n"
            "[1] mirror -c /remote/sample-directory /local/staging/ -- 10/20 (50%)\n"
        )
        lftp._Lftp__run_command = MagicMock(side_effect=["", output])
        lftp._Lftp__status_poll_needs_connection_grace = True
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=32,
            policy={"default": "off", "rules": {"transfer.lftp.status": "debug"}},
        )
        lftp.set_breadcrumb_trace(trace)
        original_remaining = lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING
        try:
            with tempfile.TemporaryDirectory() as capture_dir, \
                    patch.dict(os.environ, {
                        "SEEDSYNC_LFTP_PRIVATE_STATUS_FRAME_CAPTURE_DIR": capture_dir,
                    }, clear=True):
                lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING = 3
                statuses = lftp.status(trace_poll_correlation="lftp-poll:0123456789abcdef")
                self.assertTrue(statuses)
                self.assertTrue(lftp.last_status_poll_healthy)
                self.assertEqual("complete_success", lftp.last_status_parse_outcome)

                manifests = [
                    json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
                    for directory in Path(capture_dir).iterdir()
                ]
                self.assertEqual(1, len(manifests))
                self.assertEqual("complete_success", manifests[0]["parse_outcome"])
                self.assertTrue(all(
                    manifest["correlation"] == "lftp-poll:0123456789abcdef" and
                    manifest["poll_healthy"] is True
                    for manifest in manifests
                ))
                self.assertEqual(2, lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING)
        finally:
            lftp_mod._PRIVATE_STATUS_FRAME_CAPTURE_REMAINING = original_remaining

    def test_status_poll_trace_failure_does_not_change_unexpected_exception_propagation(self):
        lftp = self._build_status_poll_test_lftp()
        expected = RuntimeError("status worker failure")
        lftp._Lftp__run_command = MagicMock(side_effect=expected)
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.status": "debug"}},
        )
        trace.record = MagicMock(side_effect=RuntimeError("diagnostic sink failure"))
        lftp.set_breadcrumb_trace(trace)

        with self.assertRaisesRegex(RuntimeError, "status worker failure"):
            lftp.status(trace_poll_correlation="lftp-poll:0123456789abcdef")

    def test_status_exception_families_use_only_the_approved_enum(self):
        errors = (
            (pexpect.exceptions.TIMEOUT("timeout"), "timeout"),
            (OSError("os error"), "os_error"),
            (pexpect.exceptions.EOF("eof"), "eof"),
            (LftpJobStatusParserError("parser"), "parser"),
            (RuntimeError("runtime"), "runtime"),
            (ValueError("unclassified"), "unknown"),
        )
        self.assertTrue(all(
            _lftp_diagnostic_exception_family(error) == expected
            for error, expected in errors
        ))

    def test_status_poll_breadcrumb_disabled_adds_no_trace_reads(self):
        lftp = self._build_status_poll_test_lftp()
        trace = BreadcrumbTraceCollector(lambda: True, max_entries=8, policy={"default": "off", "rules": {}})
        lftp.set_breadcrumb_trace(trace)

        self.assertEqual([], lftp.status(trace_poll_correlation="lftp-poll:0123456789abcdef"))

        self.assertEqual([], trace.snapshot()["entries"])

    def test_status_poll_breadcrumb_warning_policy_keeps_only_failure_phase(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__process.expect.side_effect = pexpect.exceptions.TIMEOUT("synthetic")
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.status": "warning"}},
        )
        lftp.set_breadcrumb_trace(trace)

        self.assertEqual([], lftp.status(trace_poll_correlation="lftp-poll:0123456789abcdef"))

        events = trace.snapshot()["entries"]
        self.assertEqual(["prompt_timeout", "health"], [event["details"]["phase"] for event in events])
        self.assertFalse(events[-1]["details"]["healthy"])
        self.assertEqual(["warning", "warning"], [event["level"] for event in events])
        self.assertNotIn("jobs -v", repr(events))

    def test_status_poll_connection_grace_retry_keeps_correlation(self):
        lftp = self._build_test_lftp()
        lftp._Lftp__job_status_parser = MagicMock()
        lftp._Lftp__job_status_parser.parse.return_value = []
        lftp._Lftp__status_poll_needs_connection_grace = True

        self.assertEqual([], lftp.status(trace_poll_correlation="lftp-poll:0123456789abcdef"))

        self.assertEqual(
            [
                call("jobs -v", timeout_seconds=0, require_prompt_ready=False, status_poll=True,
                     trace_status_poll_correlation="lftp-poll:0123456789abcdef"),
                call("jobs -v", timeout_seconds=5.0, require_prompt_ready=False, status_poll=True,
                     trace_status_poll_correlation="lftp-poll:0123456789abcdef"),
            ],
            lftp._Lftp__run_command.call_args_list,
        )

    def test_status_poll_connecting_recovery_records_prompt_ready(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__process.before = b"Connecting..."
        lftp._Lftp__process.after = pexpect.TIMEOUT
        lftp._Lftp__process.expect.side_effect = [
            pexpect.exceptions.TIMEOUT("timeout"),
            pexpect.exceptions.TIMEOUT("timeout"),
            None,
        ]
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.status": "debug"}},
        )
        lftp.set_breadcrumb_trace(trace)

        with patch("lftp.lftp.time.monotonic", side_effect=[0.0, 0.01, 1.01]), patch("lftp.lftp.time.sleep"):
            lftp._Lftp__run_command(
                "jobs -v", timeout_seconds=0, require_prompt_ready=False, status_poll=True,
                trace_status_poll_correlation="lftp-poll:0123456789abcdef",
            )

        self.assertEqual(
            ["submitted", "jobs_read", "prompt_timeout", "prompt_ready"],
            [event["details"]["phase"] for event in trace.snapshot()["entries"]],
        )

    def test_queue_command_breadcrumb_warns_on_send_timeout_when_debug_is_disabled(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__process.sendline.side_effect = pexpect.exceptions.TIMEOUT("synthetic")
        trace = BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.command": "warning"}},
        )
        lftp.set_breadcrumb_trace(trace)

        with self.assertRaises(pexpect.exceptions.TIMEOUT):
            lftp._Lftp__run_command(
                "queue pget -c \"/private/source\" -o \"/private/destination\"",
                require_prompt_ready=False,
                trace_command_kind="pget",
                trace_flow_id="fractional-queue:0123456789abcdef",
            )

        events = trace.snapshot()["entries"]
        self.assertEqual(["prompt_timeout"], [event["details"]["phase"] for event in events])
        self.assertEqual(["pget"], [event["details"]["transfer_kind"] for event in events])
        self.assertNotIn("/private", repr(events))

    def test_queue_forwards_only_a_valid_opaque_command_trace_flow(self):
        lftp = self._build_test_lftp()

        lftp.queue(
            "sample.bin", False,
            trace_flow_id="fractional-queue:0123456789abcdef",
        )

        lftp._Lftp__run_command.assert_called_once_with(
            "queue pget -c \"/remote/default/sample.bin\" -o \"/local/default/\"",
            require_prompt_ready=False,
            low_latency=True,
            trace_command_kind="pget",
            trace_flow_id="fractional-queue:0123456789abcdef",
        )

    def test_queue_sidecar_breadcrumb_classifies_missing_and_is_gated(self):
        lftp = self._build_test_lftp()
        trace = MagicMock()
        trace.is_effectively_enabled.return_value = True
        lftp.set_breadcrumb_trace(trace)
        with tempfile.TemporaryDirectory() as local_dir:
            lftp.queue("private-name.bin", False, local_base_dir_path=local_dir)

        trace.is_effectively_enabled.assert_called_once_with("lftp.sidecar", "info")
        trace.record.assert_called_once()
        details = trace.record.call_args.args[2]
        self.assertEqual("missing", details["classification"])
        self.assertNotIn("private-name.bin", repr(trace.record.call_args))
        self.assertNotEqual("private-name.bin", trace.record.call_args.kwargs["corr_id"])

    def test_queue_sidecar_flow_is_opaque_and_ordinary_policy_gated(self):
        lftp = self._build_test_lftp()
        trace = BreadcrumbTraceCollector(
            lambda: True,
            policy={"default": "off", "rules": {"lftp.sidecar": "info"}},
            max_entries=8,
        )
        lftp.set_breadcrumb_trace(trace)
        flow_id = "fractional-queue:0123456789abcdef"
        with tempfile.TemporaryDirectory() as local_dir:
            lftp.queue(
                "private-name.bin", False,
                local_base_dir_path=local_dir, trace_flow_id=flow_id,
            )

        events = trace.snapshot()["entries"]
        self.assertEqual(1, len(events))
        self.assertEqual(flow_id, events[0]["flow_id"])
        self.assertNotIn("private-name.bin", repr(events))
        self.assertEqual(1, lftp._Lftp__run_command.call_count)

        with tempfile.TemporaryDirectory() as local_dir:
            lftp.queue(
                "private-name.bin", False,
                local_base_dir_path=local_dir, trace_flow_id=flow_id,
            )

        self.assertEqual(flow_id, trace.snapshot()["entries"][0]["flow_id"])
        self.assertNotIn("private-name.bin", repr(trace.snapshot()["entries"]))
        self.assertEqual(2, lftp._Lftp__run_command.call_count)

    def test_queue_sidecar_breadcrumb_classifies_rejection_and_valid_artifact(self):
        lftp = self._build_test_lftp()
        trace = MagicMock()
        trace.is_effectively_enabled.return_value = True
        lftp.set_breadcrumb_trace(trace)
        with tempfile.TemporaryDirectory() as local_dir:
            target = os.path.join(local_dir, "sample.bin.lftp")
            with open(target, "wb") as handle:
                handle.write(b"partial")
            with open(target + ".lftp-pget-status", "w") as handle:
                handle.write("size=4\n0.pos=0\n0.limit=4\n")
            lftp.queue("sample.bin", False, local_base_dir_path=local_dir)
            self.assertEqual("valid", trace.record.call_args.args[2]["classification"])

            trace.record.reset_mock()
            with open(target + ".lftp-pget-status", "w") as handle:
                handle.write("size=-2\n0.pos=0\n")
            with self.assertRaises(LftpError):
                lftp.queue("sample.bin", False, local_base_dir_path=local_dir)
            self.assertEqual("malformed", trace.record.call_args.args[2]["classification"])

    def test_queue_sidecar_breadcrumb_disabled_preserves_dispatch(self):
        lftp = self._build_test_lftp()
        trace = MagicMock()
        trace.is_effectively_enabled.return_value = False
        lftp.set_breadcrumb_trace(trace)
        with tempfile.TemporaryDirectory() as local_dir:
            lftp.queue("sample.bin", False, local_base_dir_path=local_dir)

        trace.record.assert_not_called()
        lftp._Lftp__run_command.assert_called_once()

    def test_queue_sidecar_breadcrumb_coalesces_across_interleaved_poll_event(self):
        lftp = self._build_test_lftp()
        trace = BreadcrumbTraceCollector(lambda: True, max_entries=8)
        lftp.set_breadcrumb_trace(trace)

        with tempfile.TemporaryDirectory() as local_dir:
            lftp.queue("sample.bin", False, local_base_dir_path=local_dir)
            trace.record(
                "lftp",
                "lftp_poll_snapshot",
                {"coverage": "unknown"},
                category="transfer.lftp",
                level="info",
            )
            lftp.queue("sample.bin", False, local_base_dir_path=local_dir)

        sidecar_events = [
            event for event in trace.snapshot()["entries"]
            if event["category"] == "lftp.sidecar"
        ]
        self.assertEqual(1, len(sidecar_events))
        self.assertEqual("missing", sidecar_events[0]["details"]["classification"])
        self.assertEqual(2, sidecar_events[0]["repeat_count"])

    def test_queue_sidecar_breadcrumb_keeps_valid_coverage_transition(self):
        lftp = self._build_test_lftp()
        trace = BreadcrumbTraceCollector(lambda: True, max_entries=8)
        lftp.set_breadcrumb_trace(trace)

        with tempfile.TemporaryDirectory() as local_dir:
            target = os.path.join(local_dir, "sample.bin")
            with open(target, "wb") as handle:
                handle.write(b"partial")
            lftp.queue("sample.bin", False, local_base_dir_path=local_dir)

            with open(target + ".lftp-pget-status", "w") as handle:
                handle.write("size=4\n0.pos=0\n0.limit=4\n")
            lftp.queue("sample.bin", False, local_base_dir_path=local_dir)

        sidecar_events = [
            event for event in trace.snapshot()["entries"]
            if event["category"] == "lftp.sidecar"
        ]
        self.assertEqual(2, len(sidecar_events))
        self.assertEqual(
            ["unknown", "known"],
            [event["details"]["coverage"]["sidecar_size"] for event in sidecar_events],
        )
        self.assertEqual([1, 1], [event["repeat_count"] for event in sidecar_events])

    def test_queue_dir_uses_override_paths(self):
        lftp = self._build_test_lftp()

        lftp.queue("dup", True, remote_base_dir_path="/remote/movies", local_base_dir_path="/local/movies")

        lftp._Lftp__run_command.assert_called_once_with(
            "queue mirror -c \"/remote/movies/dup\" \"/local/movies/\"",
            require_prompt_ready=False,
            low_latency=True,
        )

    def test_queue_control_command_uses_zero_pexpect_delays_and_normal_prompt_wait(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__process.before = b"queue accepted"

        def assert_zero_delays(*_args, **_kwargs):
            self.assertEqual(0, lftp._Lftp__process.delaybeforesend)
            self.assertEqual(0, lftp._Lftp__process.delayafterread)

        lftp._Lftp__process.sendline.side_effect = assert_zero_delays
        lftp._Lftp__process.expect.side_effect = assert_zero_delays

        lftp.queue("queued.bin", False)

        self.assertEqual(7, lftp._Lftp__process.delaybeforesend)
        self.assertEqual(11, lftp._Lftp__process.delayafterread)
        lftp._Lftp__process.sendline.assert_called_once_with(
            'queue pget -c "/remote/default/queued.bin" -o "/local/default/"'
        )
        lftp._Lftp__process.expect.assert_called_once_with("prompt>", timeout=30)

    def test_kill_matches_duplicate_names_by_remote_path(self):
        lftp = self._build_test_lftp()
        status_movies = LftpJobStatus(
            job_id=7,
            job_type=LftpJobStatus.Type.MIRROR,
            state=LftpJobStatus.State.RUNNING,
            name="dup",
            flags="-c",
            remote_path="/remote/movies/dup",
            local_path="/local/movies/"
        )
        status_movies.path_pair_id = "movies"
        status_tv = LftpJobStatus(
            job_id=9,
            job_type=LftpJobStatus.Type.MIRROR,
            state=LftpJobStatus.State.RUNNING,
            name="dup",
            flags="-c",
            remote_path="/remote/tv/dup",
            local_path="/local/tv/"
        )
        status_tv.path_pair_id = "tv"
        lftp.status = MagicMock(return_value=[status_movies, status_tv])

        killed = lftp.kill("dup", path_pair_id="tv", remote_path="/remote/tv/dup", local_path="/local/tv")

        self.assertTrue(killed)
        lftp._Lftp__run_command.assert_called_once_with(
            "kill 9",
            require_prompt_ready=False,
            low_latency=True,
        )

    def test_status_annotates_path_pairs_from_job_paths(self):
        lftp = self._build_test_lftp()
        lftp._Lftp__job_status_parser = MagicMock()
        lftp._Lftp__consecutive_status_errors = 0
        lftp._Lftp__last_command_timed_out = False
        lftp._Lftp__last_status_poll_healthy = True
        lftp._Lftp__path_pairs_by_id = {
            "movies": {
                "name": "Movies",
                "remote_path": "/remote/movies",
                "local_path": "/local/movies"
            },
            "tv": {
                "name": "TV",
                "remote_path": "/remote/tv",
                "local_path": "/local/tv"
            }
        }
        status = LftpJobStatus(
            job_id=5,
            job_type=LftpJobStatus.Type.MIRROR,
            state=LftpJobStatus.State.RUNNING,
            name="dup",
            flags="-c",
            remote_path="/remote/tv/dup",
            local_path="/local/tv/"
        )
        lftp._Lftp__job_status_parser.parse.return_value = [status]

        statuses = lftp.status()

        self.assertEqual("tv", statuses[0].path_pair_id)
        self.assertEqual("TV", statuses[0].path_pair_name)
        self.assertTrue(lftp.last_status_poll_healthy)

    def test_status_annotates_parsed_mirror_with_jobs_rendered_exclusion(self):
        output = (
            "jobs -v\n"
            "[0] queue (sftp://someone:@localhost)\n"
            "sftp://someone:@localhost/remote\n"
            "Queue is running.\n"
            "[1] mirror -c --exclude ^child\\\\-a\\\\.bin$ "
            "/remote/pair-a/sample-directory /local/pair-a/staging/ -- 10/20 (50%)\n"
        )
        status = LftpJobStatusParser().parse(output)[0]
        lftp = self._build_test_lftp()
        lftp._Lftp__path_pairs_by_id = {
            "pair-a": {
                "name": "Pair A",
                "remote_path": "/remote/pair-a",
                "local_path": "/local/pair-a",
            },
        }

        lftp._Lftp__annotate_status_path_pairs([status])

        self.assertEqual("pair-a", status.path_pair_id)
        self.assertEqual("Pair A", status.path_pair_name)
        self.assertEqual("sample-directory", status.name)

    def test_status_leaves_cross_pair_remote_and_local_matches_unscoped(self):
        lftp = self._build_test_lftp()
        lftp._Lftp__path_pairs_by_id = {
            "movies": {
                "name": "Movies",
                "remote_path": "/remote/movies",
                "local_path": "/local/movies",
            },
            "tv": {
                "name": "TV",
                "remote_path": "/remote/tv",
                "local_path": "/local/tv",
            },
        }
        status = LftpJobStatus(
            job_id=5,
            job_type=LftpJobStatus.Type.PGET,
            state=LftpJobStatus.State.RUNNING,
            name="cross-pair",
            flags="-c",
            remote_path="/remote/movies/cross-pair",
            local_path="/local/tv/",
        )

        lftp._Lftp__annotate_status_path_pairs([status])

        self.assertIsNone(status.path_pair_id)
        self.assertIsNone(status.path_pair_name)

    def test_status_leaves_overlapping_or_reconfigured_roots_unscoped(self):
        cases = [
            {
                "broad": {
                    "name": "Broad",
                    "remote_path": "/remote",
                    "local_path": "/local",
                },
                "specific": {
                    "name": "Specific",
                    "remote_path": "/remote/movies",
                    "local_path": "/other",
                },
                "remote_path": "/remote/movies/file.mkv",
                "local_path": "/local/file.mkv",
            },
            {
                "first": {
                    "name": "First",
                    "remote_path": "/remote/movies",
                    "local_path": "/local/movies",
                },
                "reconfigured": {
                    "name": "Reconfigured",
                    "remote_path": "/remote/movies",
                    "local_path": "/local/other",
                },
                "remote_path": "/remote/movies/file.mkv",
                "local_path": "/local/movies/file.mkv",
            },
        ]
        for case in cases:
            with self.subTest(case=case):
                lftp = self._build_test_lftp()
                pair_data = {
                    key: value for key, value in case.items()
                    if key not in {"remote_path", "local_path"}
                }
                lftp._Lftp__path_pairs_by_id = pair_data
                status = LftpJobStatus(
                    job_id=5,
                    job_type=LftpJobStatus.Type.PGET,
                    state=LftpJobStatus.State.RUNNING,
                    name="ambiguous",
                    flags="-c",
                    remote_path=case["remote_path"],
                    local_path=case["local_path"],
                )

                lftp._Lftp__annotate_status_path_pairs([status])

                self.assertIsNone(status.path_pair_id)
                self.assertIsNone(status.path_pair_name)

    def test_status_path_pair_breadcrumb_classifies_zero_one_and_multiple_remote_matches(self):
        trace = MagicMock()
        trace.is_effectively_enabled.return_value = True
        lftp = self._build_test_lftp()
        lftp.set_breadcrumb_trace(trace)
        lftp._Lftp__path_pairs_by_id = {
            "first": {
                "name": "First",
                "remote_path": "/remote/first",
                "local_path": "/local/first",
            },
            "second": {
                "name": "Second",
                "remote_path": "/remote/second",
                "local_path": "/local/second",
            },
            "broad": {
                "name": "Broad",
                "remote_path": "/remote",
                "local_path": "/local/broad",
            },
        }
        statuses = [
            LftpJobStatus(
                job_id=1, job_type=LftpJobStatus.Type.PGET,
                state=LftpJobStatus.State.RUNNING, name="zero", flags="-c",
                remote_path="/other/zero", local_path="/other/zero",
            ),
            LftpJobStatus(
                job_id=2, job_type=LftpJobStatus.Type.PGET,
                state=LftpJobStatus.State.RUNNING, name="one", flags="-c",
                remote_path="/remote/second/one", local_path="/local/second/one",
            ),
            LftpJobStatus(
                job_id=3, job_type=LftpJobStatus.Type.PGET,
                state=LftpJobStatus.State.RUNNING, name="many", flags="-c",
                remote_path="/remote/first/many", local_path="/other/many",
            ),
        ]

        lftp._Lftp__annotate_status_path_pairs(statuses)

        events = [
            event for event in trace.record.call_args_list
            if event.args[1] == "lftp_path_pair_annotation"
        ]
        self.assertEqual(3, len(events))
        details = [event.args[2] for event in events]
        self.assertEqual(
            [
                ("zero", "zero", "unscoped", "remote_no_match"),
                ("multiple", "one", "unscoped", "remote_multiple_matches"),
                ("multiple", "zero", "unscoped", "remote_multiple_matches"),
            ],
            [
                (
                    item["remote_match_cardinality"], item["local_match_cardinality"],
                    item["result"], item["reason"],
                ) for item in details
            ],
        )
        for event in events:
            self.assertEqual("transfer.lftp", event.kwargs["category"])
            self.assertEqual("info", event.kwargs["level"])
            self.assertNotIn("/remote", repr(event))
            self.assertNotIn("/local", repr(event))

    def test_status_path_pair_breadcrumb_distinguishes_local_only_and_conflict(self):
        trace = MagicMock()
        trace.is_effectively_enabled.return_value = True
        lftp = self._build_test_lftp()
        lftp.set_breadcrumb_trace(trace)
        lftp._Lftp__path_pairs_by_id = {
            "movies": {
                "name": "Movies",
                "remote_path": "/remote/movies",
                "local_path": "/local/movies",
            },
            "tv": {
                "name": "TV",
                "remote_path": "/remote/tv",
                "local_path": "/local/tv",
            },
        }
        remote_only = LftpJobStatus(
            job_id=4, job_type=LftpJobStatus.Type.PGET,
            state=LftpJobStatus.State.RUNNING, name="staging", flags="-c",
            remote_path="/remote/movies/staging", local_path="/staging/staging.lftp",
        )
        local_conflict = LftpJobStatus(
            job_id=5, job_type=LftpJobStatus.Type.PGET,
            state=LftpJobStatus.State.RUNNING, name="conflict", flags="-c",
            remote_path="/remote/movies/conflict", local_path="/local/tv/conflict.lftp",
        )

        lftp._Lftp__annotate_status_path_pairs([remote_only, local_conflict])

        events = [
            event for event in trace.record.call_args_list
            if event.args[1] == "lftp_path_pair_annotation"
        ]
        self.assertEqual(
            [("selected", "remote_only"), ("unscoped", "local_conflict")],
            [(event.args[2]["result"], event.args[2]["reason"]) for event in events],
        )
        self.assertEqual("movies", remote_only.path_pair_id)
        self.assertIsNone(local_conflict.path_pair_id)

    def test_status_path_pair_breadcrumb_disabled_does_not_build_diagnostic_identity(self):
        trace = MagicMock()
        trace.is_effectively_enabled.return_value = False
        lftp = self._build_test_lftp()
        lftp.set_breadcrumb_trace(trace)
        lftp._Lftp__path_pairs_by_id = {
            "movies": {
                "name": "Movies",
                "remote_path": "/remote/movies",
                "local_path": "/local/movies",
            },
        }
        status = LftpJobStatus(
            job_id=6, job_type=LftpJobStatus.Type.PGET,
            state=LftpJobStatus.State.RUNNING, name="sample", flags="-c",
            remote_path="/remote/movies/sample", local_path="/local/movies/sample.lftp",
        )

        with patch("lftp.lftp.opaque_trace_correlation", side_effect=AssertionError("gate missed")):
            lftp._Lftp__annotate_status_path_pairs([status])

        trace.record.assert_not_called()
        self.assertEqual("movies", status.path_pair_id)

    def test_status_path_pair_breadcrumb_collector_retrieves_opaque_job_correlation(self):
        trace = BreadcrumbTraceCollector(
            lambda: True,
            max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp": "info"}},
        )
        lftp = self._build_test_lftp()
        lftp.set_breadcrumb_trace(trace)
        lftp._Lftp__path_pairs_by_id = {
            "movies": {
                "name": "Movies",
                "remote_path": "/remote/movies",
                "local_path": "/local/movies",
            },
        }
        status = LftpJobStatus(
            job_id=7, job_type=LftpJobStatus.Type.PGET,
            state=LftpJobStatus.State.RUNNING, name="sample", flags="-c",
            remote_path="/remote/movies/sample", local_path="/local/movies/sample.lftp",
        )

        lftp._Lftp__annotate_status_path_pairs([status])

        events = [
            event for event in trace.snapshot()["entries"]
            if event["message"] == "lftp_path_pair_annotation"
        ]
        self.assertEqual(1, len(events))
        self.assertEqual("selected", events[0]["details"]["result"])
        self.assertEqual(status.job_correlation, events[0]["corr_id"])
        self.assertNotIn("sample", repr(events[0]))

    def test_status_marks_poll_unhealthy_when_jobs_command_times_out(self):
        lftp = self._build_status_poll_test_lftp(send_side_effect=pexpect.exceptions.TIMEOUT("timeout"))
        lftp.set_breadcrumb_trace(BreadcrumbTraceCollector(
            lambda: True, max_entries=8,
            policy={"default": "off", "rules": {"transfer.lftp.status": "debug"}},
        ))

        statuses = lftp.status(trace_poll_correlation="lftp-poll:0123456789abcdef")

        self.assertEqual([], statuses)
        self.assertFalse(lftp.last_status_poll_healthy)
        self.assertEqual("timeout", lftp.last_status_poll_failure_reason)
        self.assertTrue(lftp._Lftp__last_command_timed_out)
        self.assertTrue(lftp.last_command_timed_out)
        self.assertEqual(7, lftp._Lftp__process.delaybeforesend)
        lftp._Lftp__process.send.assert_called_once_with("jobs -v\n")
        lftp._Lftp__process.sendline.assert_not_called()
        lftp._Lftp__process.expect.assert_not_called()
        event = next(event for event in lftp._Lftp__breadcrumb_trace.snapshot()["entries"]
                     if event["details"]["phase"] == "prompt_timeout")
        self.assertEqual("prompt_timeout", event["details"]["phase"])
        self.assertEqual("timeout", event["details"]["exception_family"])

    def test_status_marks_poll_unhealthy_when_jobs_command_eof(self):
        lftp = self._build_status_poll_test_lftp(send_side_effect=pexpect.exceptions.EOF("eof"))

        statuses = lftp.status()

        self.assertEqual([], statuses)
        self.assertFalse(lftp.last_status_poll_healthy)
        self.assertEqual("eof", lftp.last_status_poll_failure_reason)
        self.assertTrue(lftp._Lftp__last_command_timed_out)
        self.assertEqual(7, lftp._Lftp__process.delaybeforesend)
        lftp._Lftp__process.send.assert_called_once_with("jobs -v\n")
        lftp._Lftp__process.sendline.assert_not_called()
        lftp._Lftp__process.expect.assert_not_called()

    def test_status_marks_poll_unhealthy_when_jobs_command_raises_lftp_error(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__run_command = MagicMock(side_effect=LftpError("Lftp process terminated: eof"))

        statuses = lftp.status()

        self.assertEqual([], statuses)
        self.assertFalse(lftp.last_status_poll_healthy)
        self.assertEqual("command_error", lftp.last_status_poll_failure_reason)
        self.assertTrue(lftp._Lftp__last_command_timed_out)
        lftp.logger.warning.assert_called_once()
        lftp._Lftp__run_command.assert_called_once_with(
            "jobs -v",
            timeout_seconds=0,
            require_prompt_ready=False,
            status_poll=True
        )

    def test_status_poll_failure_reason_defaults_to_safe_unhealthy_snapshot(self):
        lftp = self._build_status_poll_test_lftp()

        def unhealthy_snapshot(*args, **kwargs):
            lftp._Lftp__last_command_timed_out = True
            return ""

        lftp._Lftp__run_command = MagicMock(side_effect=unhealthy_snapshot)

        self.assertEqual([], lftp.status())
        self.assertEqual("unhealthy_snapshot", lftp.last_status_poll_failure_reason)

    def test_status_error_recovery_eof_keeps_eof_category_and_success_resets_it(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__process.before = b"get: Access failed"
        lftp._Lftp__process.expect.side_effect = [None, pexpect.exceptions.EOF("eof")]

        self.assertEqual([], lftp.status())
        self.assertFalse(lftp.last_status_poll_healthy)
        self.assertEqual("eof", lftp.last_status_poll_failure_reason)

        lftp._Lftp__last_command_timed_out = False
        lftp._Lftp__run_command = MagicMock(return_value="")
        self.assertEqual([], lftp.status())
        self.assertTrue(lftp.last_status_poll_healthy)
        self.assertIsNone(lftp.last_status_poll_failure_reason)

    def test_status_marks_poll_unhealthy_when_queue_command_echo_leaks_into_snapshot(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__job_status_parser = LftpJobStatusParser()
        lftp._Lftp__run_command = MagicMock(
            return_value='queue mirror -c "/remote/sample-directory" "/local/staging/"'
        )

        statuses = lftp.status()

        self.assertIsNone(statuses)
        self.assertFalse(lftp.last_status_poll_healthy)
        self.assertEqual("parser_error", lftp.last_status_poll_failure_reason)
        self.assertEqual(1, lftp._Lftp__consecutive_status_errors)

    def test_status_marks_poll_unhealthy_when_jobs_command_echo_interleaves_with_progress(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__job_status_parser = LftpJobStatusParser()
        lftp._Lftp__run_command = MagicMock(return_value=(
            "jobs -v\n"
            "[0] queue (sftp://example:@localhost) -- 4.5 MiB/s\n"
            "sftp://example:@localhost/remote\n"
            "Now executing: [1] mirror -c /remote/sample-directory /local/staging/ "
            "-- 4G/10G (40%) 4.5 MiB/s\n"
            "[1] mirror -c /remote/sample-directory /local/staging/ "
            "-- 4G/10G (40%) 4.5 MiB/s\n"
            "\\chunk 0-999 jobs -v\n"
        ))

        statuses = lftp.status()

        self.assertIsNone(statuses)
        self.assertFalse(lftp.last_status_poll_healthy)
        self.assertEqual("parser_error", lftp.last_status_poll_failure_reason)
        self.assertEqual(1, lftp._Lftp__consecutive_status_errors)

    def test_status_marks_poll_unhealthy_when_valid_queue_precedes_damaged_membership(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__job_status_parser = LftpJobStatusParser()
        lftp._Lftp__run_command = MagicMock(return_value=(
            "jobs -v\n"
            "[0] queue (sftp://example:@localhost)\n"
            "sftp://example:@localhost/remote\n"
            "Queue is running.\n"
            "[1] mirror --exclude " + ("\\" * 240)
        ))

        statuses = lftp.status()

        self.assertIsNone(statuses)
        self.assertFalse(lftp.last_status_poll_healthy)
        self.assertEqual("parser_error", lftp.last_status_poll_failure_reason)

    def test_status_marks_poll_unhealthy_when_jobs_command_raises_exception_pexpect(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__process.expect.side_effect = pexpect.exceptions.ExceptionPexpect("boom")

        statuses = lftp.status()

        self.assertEqual([], statuses)
        self.assertFalse(lftp.last_status_poll_healthy)
        self.assertEqual("command_error", lftp.last_status_poll_failure_reason)
        self.assertTrue(lftp._Lftp__last_command_timed_out)
        self.assertEqual(7, lftp._Lftp__process.delaybeforesend)
        self.assertEqual(11, lftp._Lftp__process.delayafterread)
        lftp._Lftp__process.send.assert_called_once_with("jobs -v\n")
        self.assertGreaterEqual(lftp._Lftp__process.expect.call_count, 1)
        self.assertTrue(all(call.kwargs.get("timeout") == 0 for call in lftp._Lftp__process.expect.call_args_list))
        lftp.logger.warning.assert_called_once()

    def test_status_marks_poll_unhealthy_when_jobs_command_raises_oserror(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__process.expect.side_effect = OSError("io failure")

        statuses = lftp.status()

        self.assertEqual([], statuses)
        self.assertFalse(lftp.last_status_poll_healthy)
        self.assertEqual("command_error", lftp.last_status_poll_failure_reason)
        self.assertTrue(lftp._Lftp__last_command_timed_out)
        self.assertEqual(7, lftp._Lftp__process.delaybeforesend)
        self.assertEqual(11, lftp._Lftp__process.delayafterread)
        lftp._Lftp__process.send.assert_called_once_with("jobs -v\n")
        self.assertGreaterEqual(lftp._Lftp__process.expect.call_count, 1)
        self.assertTrue(all(call.kwargs.get("timeout") == 0 for call in lftp._Lftp__process.expect.call_args_list))
        lftp.logger.warning.assert_called_once()

    def test_status_poll_loop_retries_until_deadline_on_timeouts(self):
        lftp = self._build_status_poll_test_lftp()
        process = lftp._Lftp__process
        call_count = {"value": 0}

        def expect_side_effect(pattern, timeout):
            call_count["value"] += 1
            raise pexpect.exceptions.TIMEOUT("timeout")

        process.expect.side_effect = expect_side_effect
        monotonic_values = iter([0.0, 0.01, 1.01])
        sleep_calls = []
        with patch("lftp.lftp.time.monotonic", side_effect=lambda: next(monotonic_values)), \
             patch("lftp.lftp.time.sleep", side_effect=lambda value: sleep_calls.append(value)):
            statuses = lftp.status()

        self.assertEqual([], statuses)
        self.assertFalse(lftp.last_status_poll_healthy)
        self.assertTrue(lftp._Lftp__last_command_timed_out)
        self.assertEqual(2, process.expect.call_count)
        self.assertTrue(all(call.kwargs.get("timeout") == 0 for call in process.expect.call_args_list))
        self.assertEqual([0.01], sleep_calls)

    def test_status_poll_waits_for_buffer_progress_with_silence_and_total_bounds(self):
        cases = (
            ("prompt", ((0.4, True), (0.8, True), (1.2, True)), True, 4),
            ("silence", ((0.5, True), (1.05, False), (1.51, False)), False, 3),
            ("cap", ((0.4, True), (0.8, True), (1.2, True), (1.7, True), (2.01, True)), False, 5),
        )
        for case, reads, completes, expects in cases:
            with self.subTest(case=case):
                lftp = self._build_status_poll_test_lftp()
                process = lftp._Lftp__process
                process.before = b""
                process._buffer = b""
                pending = iter(reads)
                now = 0.0

                def expect_response(_pattern, timeout):
                    nonlocal now
                    self.assertEqual(0, timeout)
                    current = next(pending, None)
                    if current is None:
                        self.assertTrue(completes, "read continued beyond its deadline")
                        process.before = b"framed job rows"
                        return 0
                    now, progressed = current
                    if progressed:
                        process.before += b"row fragment "
                        process._buffer = process.before
                    raise pexpect.TIMEOUT("prompt not yet available")

                process.expect.side_effect = expect_response
                with patch("lftp.lftp.time.monotonic", side_effect=lambda: now), patch("lftp.lftp.time.sleep"):
                    lftp.status()

                process.send.assert_called_once_with("jobs -v\n")
                self.assertEqual(expects, process.expect.call_count)
                self.assertEqual(completes, lftp.last_status_poll_healthy)
                self.assertEqual(not completes, lftp._Lftp__response_pending)
                lftp._Lftp__job_status_parser.parse.assert_called_once_with("framed job rows" if completes else "")

    def test_run_command_status_poll_exhausts_to_empty_snapshot(self):
        lftp = Lftp.__new__(Lftp)
        lftp.logger = MagicMock()
        lftp._Lftp__expect_pattern = "prompt>"
        lftp._Lftp__timeout = 30
        lftp._Lftp__log_command_output = False
        lftp._Lftp__pending_error = None
        lftp._Lftp__last_command_timed_out = False
        process = MagicMock()
        process.isalive.return_value = True
        process.before = b"stale buffered output"
        process.after = pexpect.TIMEOUT
        process.delaybeforesend = 7
        process.delayafterread = 11
        process.send.return_value = None
        process.expect.side_effect = pexpect.exceptions.TIMEOUT("timeout")
        lftp._Lftp__process = process

        monotonic_values = iter([0.0, 0.01, 1.01])
        with patch("lftp.lftp.time.monotonic", side_effect=lambda: next(monotonic_values)), \
             patch("lftp.lftp.time.sleep"):
            out = lftp._Lftp__run_command(
                "jobs -v",
                timeout_seconds=0,
                require_prompt_ready=False,
                status_poll=True
            )

        self.assertEqual("", out)
        self.assertTrue(lftp._Lftp__last_command_timed_out)
        self.assertEqual(2, process.expect.call_count)
        self.assertTrue(all(call.kwargs.get("timeout") == 0 for call in process.expect.call_args_list))
        self.assertEqual(7, process.delaybeforesend)
        self.assertEqual(11, process.delayafterread)

    def test_status_poll_preserves_pending_error_before_prompt_timeout(self):
        lftp = Lftp.__new__(Lftp)
        lftp.logger = MagicMock()
        lftp._Lftp__expect_pattern = "prompt>"
        lftp._Lftp__timeout = 30
        lftp._Lftp__log_command_output = False
        lftp._Lftp__pending_error = None
        lftp._Lftp__consecutive_status_errors = 0
        lftp._Lftp__last_command_timed_out = False
        lftp._Lftp__last_status_poll_healthy = True
        lftp._Lftp__path_pairs_by_id = {}
        lftp._Lftp__job_status_parser = MagicMock()
        lftp._Lftp__job_status_parser.parse.return_value = []
        process = MagicMock()
        process.isalive.return_value = True
        process.before = b"mirror: Access failed"
        process.after = pexpect.TIMEOUT
        process.delaybeforesend = 7
        process.delayafterread = 11
        process.send.return_value = None

        call_count = {"value": 0}

        def expect_side_effect(pattern, timeout):
            call_count["value"] += 1
            raise pexpect.exceptions.TIMEOUT("timeout")

        process.expect.side_effect = expect_side_effect
        lftp._Lftp__process = process

        monotonic_values = iter([0.0, 0.01, 1.01])
        with patch("lftp.lftp.time.monotonic", side_effect=lambda: next(monotonic_values)), \
             patch("lftp.lftp.time.sleep"):
            statuses = lftp.status()

        self.assertEqual([], statuses)
        self.assertEqual("Lftp status terminal reported a backend error", lftp._Lftp__pending_error)
        self.assertFalse(lftp.last_status_poll_healthy)
        self.assertTrue(lftp._Lftp__last_command_timed_out)
        self.assertGreaterEqual(call_count["value"], 2)

    def test_run_command_status_poll_preserves_recovered_connecting_output(self):
        lftp = Lftp.__new__(Lftp)
        lftp.logger = MagicMock()
        lftp._Lftp__expect_pattern = "prompt>"
        lftp._Lftp__timeout = 30
        lftp._Lftp__log_command_output = False
        lftp._Lftp__pending_error = None
        lftp._Lftp__last_command_timed_out = False
        process = MagicMock()
        process.isalive.return_value = True
        process.before = (
            b"jobs -v\n"
            b"[0] queue (sftp://someone:@localhost)\n"
            b"sftp://someone:@localhost/home/someone\n"
            b"Queue is running.\n"
            b"[1] pget -c /remote/a -o /local/\n"
            b"sftp://someone:@localhost/home/someone\n"
            b"/remote/a at 0 [Connecting...]\n"
        )
        process.after = pexpect.TIMEOUT
        process.delaybeforesend = 7
        process.delayafterread = 11
        process.send.return_value = None

        call_count = {"value": 0}

        def expect_side_effect(pattern, timeout):
            call_count["value"] += 1
            raise pexpect.exceptions.TIMEOUT("timeout")

        process.expect.side_effect = expect_side_effect
        lftp._Lftp__process = process

        monotonic_values = iter([0.0, 0.01, 1.01])
        with patch("lftp.lftp.time.monotonic", side_effect=lambda: next(monotonic_values)), \
             patch("lftp.lftp.time.sleep"):
            out = lftp._Lftp__run_command(
                "jobs -v",
                timeout_seconds=0,
                require_prompt_ready=False,
                status_poll=True
            )

        self.assertIn("[Connecting...]", out)
        self.assertGreaterEqual(call_count["value"], 2)

    def test_run_command_records_pending_error_for_common_failure_outputs(self):
        cases = [
            ("pget: Access failed: No such file (/remote/missing)", "No such file"),
            ("get: Access failed: No such file (/remote/missing)", "No such file"),
            ("mirror: Access failed: No such file (/remote/missing)", "No such file"),
            ("pget: Access failed: Wrong type", "Access failed"),
            ("mirror: Access failed: Wrong type", "Access failed"),
            ("mirror: Login failed: Login incorrect", "Login failed: Login incorrect"),
        ]
        for output, expected in cases:
            with self.subTest(output=output):
                lftp = Lftp.__new__(Lftp)
                lftp.logger = MagicMock()
                lftp._Lftp__expect_pattern = "prompt>"
                lftp._Lftp__timeout = 30
                lftp._Lftp__log_command_output = False
                lftp._Lftp__pending_error = None
                lftp._Lftp__last_command_timed_out = False
                process = MagicMock()
                process.isalive.return_value = True
                process.before = output.encode("utf8")
                process.after = pexpect.TIMEOUT
                process.delaybeforesend = 7
                process.delayafterread = 11
                process.sendline.return_value = None
                process.expect.side_effect = [pexpect.exceptions.TIMEOUT("timeout"), None]
                lftp._Lftp__process = process

                lftp._Lftp__run_command("mirror", require_prompt_ready=False)

                with self.assertRaises(LftpError) as ctx:
                    lftp.raise_pending_error()
                self.assertIn(expected, str(ctx.exception))

    def test_status_restores_process_read_delays_after_poll(self):
        lftp = self._build_status_poll_test_lftp()

        statuses = lftp.status()

        self.assertEqual([], statuses)
        self.assertEqual(7, lftp._Lftp__process.delaybeforesend)
        self.assertEqual(11, lftp._Lftp__process.delayafterread)

    def test_run_command_preserves_process_read_delays_when_not_status_poll(self):
        lftp = Lftp.__new__(Lftp)
        lftp.logger = MagicMock()
        lftp._Lftp__expect_pattern = "prompt>"
        lftp._Lftp__timeout = 30
        lftp._Lftp__log_command_output = False
        lftp._Lftp__pending_error = None
        lftp._Lftp__last_command_timed_out = False
        process = MagicMock()
        process.isalive.return_value = True
        process.before = b"command output"
        process.after = b"prompt>"
        process.delaybeforesend = 7
        process.delayafterread = 11
        process.expect.side_effect = [None, None]
        lftp._Lftp__process = process

        out = lftp._Lftp__run_command("ls")

        self.assertEqual("command output", out)
        self.assertEqual(7, process.delaybeforesend)
        self.assertEqual(11, process.delayafterread)

    def test_status_logs_bounded_summary_when_verbose(self):
        lftp = self._build_status_poll_test_lftp()
        lftp._Lftp__log_command_output = True
        lftp._Lftp__process.before = b"jobs -v\nvery long raw payload"

        statuses = lftp.status()

        self.assertEqual([], statuses)
        lftp.logger.debug.assert_not_called()

    def test_run_command_logs_verbose_output_when_not_status_poll(self):
        lftp = Lftp.__new__(Lftp)
        lftp.logger = MagicMock()
        lftp._Lftp__expect_pattern = "prompt>"
        lftp._Lftp__timeout = 30
        lftp._Lftp__log_command_output = True
        lftp._Lftp__pending_error = None
        lftp._Lftp__last_command_timed_out = False
        process = MagicMock()
        process.isalive.return_value = True
        process.before = b"raw payload"
        process.after = b"prompt>"
        process.expect.side_effect = [None, None]
        lftp._Lftp__process = process

        out = lftp._Lftp__run_command("ls")

        self.assertEqual("raw payload", out)
        self.assertTrue(any("command: b'ls'" in str(call.args[0]) for call in lftp.logger.debug.call_args_list if call.args))
        self.assertTrue(any("out (11 bytes):" in str(call.args[0]) for call in lftp.logger.debug.call_args_list if call.args))
        self.assertTrue(any("after: prompt>" in str(call.args[0]) for call in lftp.logger.debug.call_args_list if call.args))

    def test_status_uses_short_timeout_budget_for_jobs_command(self):
        lftp = self._build_test_lftp()
        lftp._Lftp__job_status_parser = MagicMock()
        lftp._Lftp__job_status_parser.parse.return_value = []

        statuses = lftp.status()

        self.assertEqual([], statuses)
        lftp._Lftp__run_command.assert_called_once_with(
            "jobs -v",
            timeout_seconds=0,
            require_prompt_ready=False,
            status_poll=True
        )

    def test_status_marks_poll_unhealthy_when_parser_error_is_suppressed(self):
        lftp = self._build_test_lftp()
        lftp._Lftp__job_status_parser = MagicMock()
        lftp._Lftp__job_status_parser.parse.side_effect = LftpJobStatusParserError("bad status")
        lftp._Lftp__consecutive_status_errors = 0
        lftp._Lftp__last_command_timed_out = False
        lftp._Lftp__last_status_poll_healthy = True

        statuses = lftp.status()

        self.assertIsNone(statuses)
        self.assertFalse(lftp.last_status_poll_healthy)

    def test_status_returns_none_when_parser_error_is_tolerated_during_connection_grace_retry(self):
        lftp = self._build_test_lftp()
        lftp._Lftp__job_status_parser = MagicMock()
        lftp._Lftp__job_status_parser.parse.side_effect = LftpJobStatusParserError("bad status")
        lftp._Lftp__consecutive_status_errors = 0
        lftp._Lftp__last_command_timed_out = False
        lftp._Lftp__last_status_poll_healthy = True
        lftp._Lftp__status_poll_needs_connection_grace = True

        statuses = lftp.status()

        self.assertIsNone(statuses)
        self.assertFalse(lftp.last_status_poll_healthy)
        self.assertEqual(2, lftp._Lftp__job_status_parser.parse.call_count)
        self.assertEqual(2, lftp._Lftp__run_command.call_count)

    def test_status_drops_stale_queue_snapshot_after_command_failure(self):
        lftp = self._build_test_lftp()
        lftp._Lftp__job_status_parser = LftpJobStatusParser()
        lftp._Lftp__run_command = MagicMock(return_value=(
            "[0] queue (sftp://someone:@localhost)\n"
            "sftp://someone:@localhost/home/someone\n"
            "Queue is running.\n"
            "Commands queued:\n"
            " 1. mirror -c /remote/c /local/\n"
            "mirror: Access failed: Wrong type\n"
        ))

        statuses = lftp.status()

        self.assertEqual([], statuses)
        lftp._Lftp__run_command.assert_called_once_with(
            "jobs -v",
            timeout_seconds=0,
            require_prompt_ready=False,
            status_poll=True
        )

    def test_status_ignores_command_failure_before_jobs_slice(self):
        lftp = self._build_test_lftp()
        lftp._Lftp__job_status_parser = LftpJobStatusParser()
        lftp._Lftp__run_command = MagicMock(return_value=(
            "mirror: Access failed: Wrong type\n"
            "jobs -v\n"
            "[0] queue (sftp://someone:@localhost)  -- 90 B/s\n"
            "sftp://someone:@localhost/home/someone\n"
            "Now executing: [1] mirror -c /tmp/test_lftp_rm_s6oau/remote/a /tmp/test_lftp_rm_s6oau/local/ -- 345/26M (0%) 90 B/s\n"
            "[1] mirror -c /tmp/test_lftp_rm_s6oau/remote/a /tmp/test_lftp_rm_s6oau/local/  -- 345/26M (0%) 90 B/s\n"
        ))

        statuses = lftp.status()

        self.assertEqual(1, len(statuses))
        self.assertEqual("a", statuses[0].name)
        self.assertEqual(LftpJobStatus.State.RUNNING, statuses[0].state)

    def test_run_command_logs_warning_on_timeout(self):
        lftp = Lftp.__new__(Lftp)
        lftp.logger = MagicMock()
        lftp._Lftp__expect_pattern = "prompt>"
        lftp._Lftp__timeout = 30
        lftp._Lftp__log_command_output = False
        lftp._Lftp__pending_error = None
        lftp._Lftp__last_command_timed_out = False
        process = MagicMock()
        process.isalive.return_value = True
        process.before = b"harmless output"
        process.after = pexpect.TIMEOUT
        process.expect.side_effect = [None, pexpect.exceptions.TIMEOUT("timeout")]
        lftp._Lftp__process = process

        out = lftp._Lftp__run_command("ls")

        self.assertEqual("harmless output", out)
        lftp.logger.warning.assert_called_once_with("Lftp timeout exception")
        self.assertTrue(lftp._Lftp__last_command_timed_out)

    def test_ensure_prompt_ready_returns_when_prompt_is_ready(self):
        lftp = Lftp.__new__(Lftp)
        lftp.logger = MagicMock()
        lftp._Lftp__expect_pattern = "prompt>"
        process = MagicMock()
        process.expect.return_value = None
        lftp._Lftp__process = process

        lftp._Lftp__ensure_prompt_ready("running command")

        process.expect.assert_called_once_with("prompt>", timeout=1)
        process.sendline.assert_not_called()

    def test_ensure_prompt_ready_recovers_once_after_initial_timeout(self):
        lftp = Lftp.__new__(Lftp)
        lftp.logger = MagicMock()
        lftp._Lftp__expect_pattern = "prompt>"
        process = MagicMock()
        process.before = b"stale output"
        process.expect.side_effect = [pexpect.exceptions.TIMEOUT("timeout"), None]
        lftp._Lftp__process = process

        lftp._Lftp__ensure_prompt_ready("running command")

        self.assertEqual(
            [
                call("prompt>", timeout=1),
                call("prompt>", timeout=3),
            ],
            process.expect.call_args_list
        )
        process.sendline.assert_called_once_with()
        lftp.logger.warning.assert_not_called()

    def test_ensure_prompt_ready_raises_lftp_error_after_retry_timeout(self):
        lftp = Lftp.__new__(Lftp)
        lftp.logger = MagicMock()
        lftp._Lftp__expect_pattern = "prompt>"
        process = MagicMock()
        process.before = b"stale output"
        process.expect.side_effect = [pexpect.exceptions.TIMEOUT("timeout"), pexpect.exceptions.TIMEOUT("timeout")]
        lftp._Lftp__process = process

        with self.assertRaises(LftpError) as ctx:
            lftp._Lftp__ensure_prompt_ready("running command")

        self.assertIn("not ready", str(ctx.exception))
        self.assertEqual(
            [
                call("prompt>", timeout=1),
                call("prompt>", timeout=3),
            ],
            process.expect.call_args_list
        )
        process.sendline.assert_called_once_with()
        lftp.logger.warning.assert_called_once_with("Lftp timeout exception")

    def test_run_command_recovers_prompt_readiness_after_retry_before_send(self):
        lftp = Lftp.__new__(Lftp)
        lftp.logger = MagicMock()
        lftp._Lftp__expect_pattern = "prompt>"
        lftp._Lftp__timeout = 30
        lftp._Lftp__log_command_output = False
        lftp._Lftp__pending_error = None
        lftp._Lftp__last_command_timed_out = False
        process = MagicMock()
        process.isalive.return_value = True
        process.after = pexpect.TIMEOUT
        call_count = {"value": 0}

        def expect_side_effect(*args, **kwargs):
            call_count["value"] += 1
            if call_count["value"] == 1:
                process.before = b"stale output"
                raise pexpect.exceptions.TIMEOUT("timeout")
            if call_count["value"] == 2:
                process.before = b""
                return None
            if call_count["value"] == 3:
                process.before = b"command output"
                return None
            raise AssertionError("Unexpected expect call")

        process.expect.side_effect = expect_side_effect
        lftp._Lftp__process = process

        out = lftp._Lftp__run_command("ls")

        self.assertEqual("command output", out)
        self.assertEqual([call(), call("ls")], process.sendline.call_args_list)
        lftp.logger.warning.assert_not_called()

    def test_kill_all_skips_prompt_readiness_probe(self):
        lftp = Lftp.__new__(Lftp)
        lftp.logger = MagicMock()
        lftp._Lftp__expect_pattern = "prompt>"
        lftp._Lftp__timeout = 30
        lftp._Lftp__log_command_output = False
        lftp._Lftp__pending_error = None
        lftp._Lftp__run_command = MagicMock()
        process = MagicMock()
        process.isalive.return_value = True
        lftp._Lftp__process = process

        lftp.kill_all()

        self.assertEqual(
            [
                call("queue -d *", require_prompt_ready=False),
                call("kill all", require_prompt_ready=False, timeout_seconds=0),
            ],
            lftp._Lftp__run_command.call_args_list
        )

    def test_run_command_logs_warning_on_error_recovery_timeout(self):
        lftp = Lftp.__new__(Lftp)
        lftp.logger = MagicMock()
        lftp._Lftp__expect_pattern = "prompt>"
        lftp._Lftp__timeout = 30
        lftp._Lftp__log_command_output = False
        lftp._Lftp__pending_error = None
        lftp._Lftp__last_command_timed_out = False
        process = MagicMock()
        process.isalive.return_value = True
        process.before = b"mirror: Access failed"
        process.after = pexpect.TIMEOUT
        process.expect.side_effect = [None, None, pexpect.exceptions.TIMEOUT("timeout")]
        lftp._Lftp__process = process

        out = lftp._Lftp__run_command("mirror")

        self.assertEqual("mirror: Access failed", out)
        self.assertEqual("mirror: Access failed", lftp._Lftp__pending_error)
        lftp.logger.warning.assert_called_once_with("Lftp timeout exception")


    def setUp(self):
        for name, value in (("_PRIVATE_STATUS_FRAME_CAPTURE_ROLES", set()), ("_PRIVATE_STATUS_FRAME_CAPTURE_PATHS", {}), ("_PRIVATE_STATUS_FRAME_ANOMALY_PATHS", {}), ("_PRIVATE_STATUS_FRAME_ANOMALY_ATTEMPTS", set())):
            reset = patch.object(lftp_mod, name, value)
            reset.start()
            self.addCleanup(reset.stop)
        unit_only_methods = {
            "test_timed_out_pty_response_is_synchronized_before_next_status",
            "test_queue_and_stop_do_not_send_while_previous_response_is_unresolved",
            "test_owned_response_synchronization_recovers_commands_and_reports_eof",
            "test_response_synchronization_and_new_status_share_original_budget",
            "test_late_predecessor_errors_reject_send_without_fresh_membership",
            "test_private_status_later_timeout_is_captured_after_connection_anomaly",
            "test_private_status_anomaly_budget_reserves_roles_and_relations_match_predecessor",
            "test_private_status_failed_attempts_bound_retained_partial_writes",
            "test_private_status_transition_budget_and_exact_input_identity",
            "test_private_status_capture_three_modes_preserve_primary_and_grace_authority",
            "test_queue_uses_override_paths",
            "test_queue_command_breadcrumb_is_opt_in_and_opaque",
            "test_pty_queue_breadcrumb_requires_explicit_rule_and_records_no_payload",
            "test_pty_queue_breadcrumb_records_write_and_prompt_boundaries_without_payload",
            "test_pty_queue_breadcrumb_warning_mode_retains_send_failures_without_payload_reads",
            "test_pty_queue_breadcrumb_records_os_error_before_reraising",
            "test_queue_command_breadcrumb_includes_only_bounded_scale_metrics",
            "test_queue_command_breadcrumb_bounds_large_exact_exclusion_scale",
            "test_queue_command_breadcrumb_handles_unencodable_metric_input",
            "test_status_poll_breadcrumb_is_opt_in_and_joins_the_opaque_poll_token",
            "test_status_poll_breadcrumb_exposes_independent_boundary_outcomes",
            "test_private_status_frame_capture_is_disabled_before_any_file_io",
            "test_private_status_frame_capture_writes_capped_atomic_private_pair",
            "test_status_captures_private_frame_on_parser_failure_before_error_reporting",
            "test_status_success_does_not_consume_private_frame_capture",
            "test_empty_healthy_status_does_not_consume_private_frame_capture",
            "test_partial_queue_empty_status_captures_first_anomaly",
            "test_partial_queue_prefix_is_returned_without_authoritative_health",
            "test_complete_blank_poll_after_partial_queue_restores_idle_authority",
            "test_healthy_status_frame_capture_joins_actual_parser_jobs_to_pair_annotations",
            "test_healthy_status_frame_capture_io_failure_preserves_status_result",
            "test_connection_grace_status_frame_capture_records_both_healthy_parse_boundaries",
            "test_status_poll_parser_failure_records_parser_family_and_preserves_result",
            "test_status_poll_trace_failure_does_not_change_unexpected_exception_propagation",
            "test_status_exception_families_use_only_the_approved_enum",
            "test_status_poll_breadcrumb_disabled_adds_no_trace_reads",
            "test_status_poll_breadcrumb_warning_policy_keeps_only_failure_phase",
            "test_status_poll_connection_grace_retry_keeps_correlation",
            "test_status_poll_connecting_recovery_records_prompt_ready",
            "test_queue_command_breadcrumb_warns_on_send_timeout_when_debug_is_disabled",
            "test_queue_forwards_only_a_valid_opaque_command_trace_flow",
            "test_queue_sidecar_breadcrumb_classifies_missing_and_is_gated",
            "test_queue_sidecar_breadcrumb_classifies_rejection_and_valid_artifact",
            "test_queue_sidecar_breadcrumb_disabled_preserves_dispatch",
            "test_queue_sidecar_breadcrumb_coalesces_across_interleaved_poll_event",
            "test_queue_sidecar_breadcrumb_keeps_valid_coverage_transition",
            "test_kill_matches_duplicate_names_by_remote_path",
            "test_set_skips_prompt_readiness_probe",
            "test_status_annotates_path_pairs_from_job_paths",
            "test_status_leaves_cross_pair_remote_and_local_matches_unscoped",
            "test_status_leaves_overlapping_or_reconfigured_roots_unscoped",
            "test_status_marks_poll_unhealthy_when_jobs_command_times_out",
            "test_status_marks_poll_unhealthy_when_jobs_command_eof",
            "test_status_marks_poll_unhealthy_when_jobs_command_raises_lftp_error",
            "test_status_marks_poll_unhealthy_when_queue_command_echo_leaks_into_snapshot",
            "test_status_marks_poll_unhealthy_when_jobs_command_echo_interleaves_with_progress",
            "test_status_marks_poll_unhealthy_when_jobs_command_raises_exception_pexpect",
            "test_status_marks_poll_unhealthy_when_jobs_command_raises_oserror",
            "test_status_poll_discards_stale_terminal_prompt_before_sending",
            "test_status_poll_terminal_backlog_is_unhealthy_and_does_not_send",
            "test_status_poll_terminal_backend_error_is_visible_without_sending",
            "test_status_poll_terminal_host_key_error_spanning_chunks_does_not_send",
            "test_status_poll_terminal_eof_is_unhealthy_without_sending",
            "test_status_logs_bounded_summary_when_verbose",
            "test_status_uses_short_timeout_budget_for_jobs_command",
            "test_run_command_logs_verbose_output_when_not_status_poll",
            "test_run_command_status_poll_exhausts_to_empty_snapshot",
            "test_run_command_preserves_process_read_delays_when_not_status_poll",
            "test_status_poll_preserves_pending_error_before_prompt_timeout",
            "test_run_command_status_poll_preserves_recovered_connecting_output",
            "test_run_command_records_pending_error_for_common_failure_outputs",
            "test_status_marks_poll_unhealthy_when_parser_error_is_suppressed",
            "test_status_drops_stale_queue_snapshot_after_command_failure",
            "test_status_ignores_command_failure_before_jobs_slice",
            "test_run_command_logs_warning_on_timeout",
            "test_ensure_prompt_ready_returns_when_prompt_is_ready",
            "test_ensure_prompt_ready_recovers_once_after_initial_timeout",
            "test_ensure_prompt_ready_raises_lftp_error_after_retry_timeout",
            "test_run_command_recovers_prompt_readiness_after_retry_before_send",
            "test_kill_all_skips_prompt_readiness_probe",
            "test_run_command_logs_warning_on_error_recovery_timeout",
            "test_queue_dir_uses_override_paths",
            "test_status_poll_loop_retries_until_deadline_on_timeouts",
            "test_status_poll_waits_for_buffer_progress_with_silence_and_total_bounds",
            "test_status_restores_process_read_delays_after_poll",
            "test_status_returns_none_when_parser_error_is_tolerated_during_connection_grace_retry",
            "test_docker_runtime_user_ssh_config_guardrail",
            "test_net_socket_buffer",
        }
        if self._testMethodName in unit_only_methods:
            return
        if os.name == "nt":
            self.skipTest("Requires POSIX pexpect.spawn and /usr/bin/lftp")

        # Delete and recreate the local dir
        shutil.rmtree(os.path.join(TestLftp.temp_dir, "local"))
        os.mkdir(os.path.join(TestLftp.temp_dir, "local"))
        self.local_dir = os.path.join(TestLftp.temp_dir, "local")
        self.remote_dir = os.path.join(TestLftp.temp_dir, "remote")

        # Note: seedsynctest account must be set up. See DeveloperReadme.md for details
        self.host = "localhost"
        self.port = 22
        self.user = "seedsynctest"
        self.password = "seedsyncpass"

        # Default lftp instance - use key-based login
        self.lftp = Lftp(address=self.host, port=self.port, user=self.user, password=None)
        self.lftp.set_base_remote_dir_path(self.remote_dir)
        self.lftp.set_base_local_dir_path(self.local_dir)
        self.lftp.set_verbose_logging(True)

        logger = logging.getLogger()
        logger.setLevel(logging.DEBUG)
        handler = logging.StreamHandler(sys.stdout)
        formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(name)s - %(message)s")
        handler.setFormatter(formatter)
        logger.addHandler(handler)
        self.addCleanup(logger.removeHandler, handler)

    def tearDown(self):
        if not hasattr(self, "lftp"):
            return
        try:
            self.lftp.raise_pending_error()
        finally:
            self.lftp.exit()

    @requires_live_ssh
    def test_pty_command_echo_is_disabled(self):
        self.assertFalse(self.lftp._Lftp__process.getecho())

    @requires_live_ssh
    def test_num_connections_per_dir_file(self):
        self.lftp.num_connections_per_dir_file = 5
        self.assertEqual(5, self.lftp.num_connections_per_dir_file)
        with self.assertRaises(ValueError):
            self.lftp.num_connections_per_dir_file = -1

    @requires_live_ssh
    def test_num_connections_per_root_file(self):
        self.lftp.num_connections_per_root_file = 5
        self.assertEqual(5, self.lftp.num_connections_per_root_file)
        with self.assertRaises(ValueError):
            self.lftp.num_connections_per_root_file = -1

    @requires_live_ssh
    def test_num_parallel_files(self):
        self.lftp.num_parallel_files = 5
        self.assertEqual(5, self.lftp.num_parallel_files)
        with self.assertRaises(ValueError):
            self.lftp.num_parallel_files = -1

    @requires_live_ssh
    def test_num_max_total_connections(self):
        self.lftp.num_max_total_connections = 5
        self.assertEqual(5, self.lftp.num_max_total_connections)
        self.lftp.num_max_total_connections = 0
        self.assertEqual(0, self.lftp.num_max_total_connections)
        with self.assertRaises(ValueError):
            self.lftp.num_max_total_connections = -1

    @requires_live_ssh
    def test_rate_limit(self):
        self.lftp.rate_limit = 500
        self.assertEqual("500", self.lftp.rate_limit)
        self.lftp.rate_limit = "2k"
        self.assertEqual("2k", self.lftp.rate_limit)
        self.lftp.rate_limit = "1M"
        self.assertEqual("1M", self.lftp.rate_limit)

    def test_net_socket_buffer(self):
        lftp = Lftp.__new__(Lftp)
        lftp._Lftp__run_command = MagicMock(return_value="")

        lftp.net_socket_buffer = 8388608

        lftp._Lftp__run_command.assert_called_once_with(
            "set net:socket-buffer 8388608",
            require_prompt_ready=False
        )
        lftp._Lftp__run_command.reset_mock()

        lftp.net_socket_buffer = "512K"

        lftp._Lftp__run_command.assert_called_once_with(
            "set net:socket-buffer 512K",
            require_prompt_ready=False
        )
        lftp._Lftp__run_command.reset_mock()

        lftp.net_socket_buffer = "2k"

        lftp._Lftp__run_command.assert_called_once_with(
            "set net:socket-buffer 2K",
            require_prompt_ready=False
        )
        lftp._Lftp__run_command.reset_mock()

        lftp.net_socket_buffer = ""

        lftp._Lftp__run_command.assert_not_called()

        with self.assertRaises(ConfigError):
            lftp.net_socket_buffer = "512KB"

    def test_xfer_verify_and_command(self):
        lftp = Lftp.__new__(Lftp)
        state = {
            "xfer_verify": False,
            "xfer_verify_command": "sha256sum",
        }

        def run_command(command, *args, **kwargs):
            if command == "set xfer:verify 1":
                state["xfer_verify"] = True
                return ""
            if command == "set xfer:verify 0":
                state["xfer_verify"] = False
                return ""
            if command == "set xfer:verify-command md5sum":
                state["xfer_verify_command"] = "md5sum"
                return ""
            if command == "set xfer:verify-command sha256sum":
                state["xfer_verify_command"] = "sha256sum"
                return ""
            if command == "set -a | grep xfer:verify-command":
                return "set xfer:verify-command {}".format(state["xfer_verify_command"])
            if command == "set -a | grep xfer:verify":
                return "set xfer:verify {}".format("true" if state["xfer_verify"] else "false")
            return ""

        lftp._Lftp__run_command = MagicMock(side_effect=run_command)

        lftp.xfer_verify = True
        self.assertTrue(lftp.xfer_verify)
        lftp.xfer_verify_command = "md5sum"
        self.assertEqual("md5sum", lftp.xfer_verify_command)
        lftp.xfer_verify = False
        self.assertFalse(lftp.xfer_verify)

        self.assertEqual(
            [
                ("set xfer:verify 1", {"require_prompt_ready": False}),
                ("set -a | grep xfer:verify", {}),
                ("set xfer:verify-command md5sum", {"require_prompt_ready": False}),
                ("set -a | grep xfer:verify-command", {}),
                ("set xfer:verify 0", {"require_prompt_ready": False}),
                ("set -a | grep xfer:verify", {}),
            ],
            [
                (call.args[0], call.kwargs)
                for call in lftp._Lftp__run_command.call_args_list
            ]
        )

    @requires_live_ssh
    def test_min_chunk_size(self):
        self.lftp.min_chunk_size = 500
        self.assertEqual("500", self.lftp.min_chunk_size)
        self.lftp.min_chunk_size = "2k"
        self.assertEqual("2k", self.lftp.min_chunk_size)
        self.lftp.min_chunk_size = "1M"
        self.assertEqual("1M", self.lftp.min_chunk_size)

    @requires_live_ssh
    def test_num_parallel_jobs(self):
        self.lftp.num_parallel_jobs = 5
        self.assertEqual(5, self.lftp.num_parallel_jobs)
        with self.assertRaises(ValueError):
            self.lftp.num_parallel_jobs = -1

    @requires_live_ssh
    def test_move_background_on_exit(self):
        self.lftp.move_background_on_exit = True
        self.assertEqual(True, self.lftp.move_background_on_exit)
        self.lftp.move_background_on_exit = False
        self.assertEqual(False, self.lftp.move_background_on_exit)

    @requires_live_ssh
    def test_use_temp_file(self):
        self.lftp.use_temp_file = True
        self.assertEqual(True, self.lftp.use_temp_file)
        self.lftp.use_temp_file = False
        self.assertEqual(False, self.lftp.use_temp_file)

    @requires_live_ssh
    def test_temp_file_name(self):
        self.lftp.temp_file_name = "*.lftp"
        self.assertEqual("*.lftp", self.lftp.temp_file_name)
        self.lftp.temp_file_name = "*.temp"
        self.assertEqual("*.temp", self.lftp.temp_file_name)

    @requires_live_ssh
    def test_sftp_auto_confirm(self):
        self.lftp.sftp_auto_confirm = True
        self.assertEqual(True, self.lftp.sftp_auto_confirm)
        self.lftp.sftp_auto_confirm = False
        self.assertEqual(False, self.lftp.sftp_auto_confirm)

    @requires_live_ssh
    def test_sftp_connect_program(self):
        self.lftp.sftp_connect_program = "program -a -f"
        self.assertEqual("\"program -a -f\"", self.lftp.sftp_connect_program)
        self.lftp.sftp_connect_program = "\"abc -d\""
        self.assertEqual("\"abc -d\"", self.lftp.sftp_connect_program)

    @requires_live_ssh
    def test_status_empty(self):
        statuses = self.lftp.status()
        self.assertEqual(0, len(statuses))

    @requires_live_ssh
    def test_queue_file(self):
        self.lftp.rate_limit = 10  # so jobs don't finish right away
        self.lftp.queue("c", False)
        while True:
            statuses = self.lftp.status()
            if len(statuses) > 0:
                break
        self.assertEqual(1, len(statuses))
        self.assertEqual("c", statuses[0].name)
        self.assertEqual(LftpJobStatus.Type.PGET, statuses[0].type)
        self.assertEqual(LftpJobStatus.State.RUNNING, statuses[0].state)

    @requires_live_ssh
    def test_queue_dir(self):
        self.lftp.rate_limit = 10  # so jobs don't finish right away
        self.lftp.queue("a", True)
        while True:
            statuses = self.lftp.status()
            if len(statuses) > 0:
                break
        self.assertEqual(1, len(statuses))
        self.assertEqual("a", statuses[0].name)
        self.assertEqual(LftpJobStatus.Type.MIRROR, statuses[0].type)
        self.assertEqual(LftpJobStatus.State.RUNNING, statuses[0].state)

    @requires_live_ssh
    @pytest.mark.timeout(30)
    def test_status_poll_terminal_drain_keeps_419_exclusion_sftp_mirror_progressing(self):
        """Exercise the status-owner drain against the real local SFTP fixture.

        This deliberately has no reader outside ``Lftp``.  It samples queued
        PTY and SFTP response pipes without consuming them, then proves that
        authoritative ``jobs -v`` parsing and canonical local bytes continue
        advancing across the scheduled polls.
        """
        if not os.path.isdir("/proc"):
            self.skipTest("requires Linux /proc pipe inspection")
        try:
            import fcntl
            import termios
        except ImportError:
            self.skipTest("requires POSIX FIONREAD support")

        target_name = "terminal-drain-419"
        remote_target = os.path.join(self.remote_dir, target_name)
        os.mkdir(remote_target)
        payload = b"terminal-drain-fixture" * 4096
        for index in range(4):
            with open(os.path.join(remote_target, "payload-{:02d}.bin".format(index)), "wb") as handle:
                # Keep physical coverage active after the first long jobs-v
                # header, rather than allowing admission to finish the whole
                # fixture before the scheduled status window begins.
                for _ in range(384):
                    handle.write(payload)

        # Match the production-shaped 4/4/16 connection contract.  Exact
        # neutral leaf exclusions make ``jobs -v`` render the long header
        # without exposing any real names in the test evidence.
        self.lftp.num_parallel_files = 4
        self.lftp.num_connections_per_root_file = 4
        self.lftp.num_connections_per_dir_file = 4
        self.lftp.num_max_total_connections = 16
        self.lftp.rate_limit = "512K"
        self.lftp.set_verbose_logging(False)
        exclusions = [
            ExactPathExclusion("trusted-final-{:03d}-{}".format(index, "x" * 64))
            for index in range(419)
        ]

        original_run_command = self.lftp._Lftp__run_command
        commands = []

        def record_command(command, *args, **kwargs):
            commands.append((command, bool(kwargs.get("status_poll"))))
            return original_run_command(command, *args, **kwargs)

        self.lftp._Lftp__run_command = record_command
        self.addCleanup(setattr, self.lftp, "_Lftp__run_command", original_run_command)

        def fionread_fd(fd):
            value = bytearray(struct.calcsize("I"))
            fcntl.ioctl(fd, termios.FIONREAD, value, True)
            return struct.unpack("I", value)[0]

        def descendant_ssh_pids(parent_pid):
            # One process snapshot per sample. Rescanning all of /proc for
            # every SSH child can consume the whole observation window.
            children = {}
            with os.scandir("/proc") as entries:
                for entry in entries:
                    if not entry.name.isdecimal():
                        continue
                    try:
                        with open(os.path.join(entry.path, "status"), encoding="utf-8") as status_file:
                            parent = next(int(line.split()[1]) for line in status_file if line.startswith("PPid:"))
                    except (OSError, StopIteration, ValueError):
                        continue
                    children.setdefault(parent, []).append(int(entry.name))

            pending = [parent_pid]
            descendants = []
            while pending:
                for pid in children.pop(pending.pop(), ()):
                    pending.append(pid)
                    try:
                        with open(f"/proc/{pid}/comm", encoding="utf-8") as comm_file:
                            if comm_file.read().strip() == "ssh":
                                descendants.append(pid)
                    except OSError:
                        continue
            return descendants

        def linked_pipe_bytes(lftp_pid, ssh_pids):
            try:
                ssh_pipes = {
                    os.readlink(os.path.join("/proc", str(pid), "fd", fd))
                    for pid in ssh_pids for fd in os.listdir(os.path.join("/proc", str(pid), "fd"))
                    if os.path.islink(os.path.join("/proc", str(pid), "fd", fd))
                    and os.readlink(os.path.join("/proc", str(pid), "fd", fd)).startswith("pipe:[")
                }
                values = []
                for fd_name in os.listdir(os.path.join("/proc", str(lftp_pid), "fd")):
                    fd_path = os.path.join("/proc", str(lftp_pid), "fd", fd_name)
                    if os.readlink(fd_path) not in ssh_pipes:
                        continue
                    descriptor = None
                    try:
                        descriptor = os.open(fd_path, os.O_RDONLY | os.O_NONBLOCK)
                        values.append(fionread_fd(descriptor))
                    except OSError:
                        continue
                    finally:
                        if descriptor is not None:
                            os.close(descriptor)
                return tuple(values)
            except OSError:
                return ()

        def canonical_local_bytes():
            """Return pget coverage plus allocated payload/sidecar bytes.

            LFTP may preallocate a sparse MIRROR target before its contents
            arrive.  A valid pget sidecar is the authoritative coverage
            signal; file allocation remains a structural secondary value.
            """
            root = os.path.join(self.local_dir, target_name)
            allocated_payload = 0
            allocated_sidecars = 0
            sidecar_coverage = 0
            for directory, _subdirs, names in os.walk(root):
                for name in names:
                    path = os.path.join(directory, name)
                    allocated_bytes = os.stat(path).st_blocks * 512
                    if name.endswith(".lftp-pget-status"):
                        allocated_sidecars += allocated_bytes
                        with open(path, "rb") as handle:
                            parsed = parse_lftp_pget_status_bytes(
                                handle.read(MAX_LFTP_PGET_STATUS_BYTES + 1)
                            )
                        self.assertIsNotNone(parsed)
                        sidecar_coverage += parsed.covered_size
                    else:
                        allocated_payload += allocated_bytes
            return sidecar_coverage, allocated_payload, allocated_sidecars

        self.lftp.queue(target_name, True, exclude_patterns=exclusions)
        mirror_commands = [command for command, status_poll in commands if not status_poll]
        self.assertEqual(1, len(mirror_commands))
        self.assertEqual(419, mirror_commands[0].count("--exclude "))

        process = self.lftp._Lftp__process
        samples = []
        deadline = time.monotonic() + 18
        while time.monotonic() < deadline and len(samples) < 6:
            pty_before = fionread_fd(process.child_fd)
            ssh_pids = descendant_ssh_pids(process.pid)
            pipe_before = linked_pipe_bytes(process.pid, ssh_pids)
            statuses = self.lftp.status()
            covered_bytes, allocated_payload, sidecar_bytes = canonical_local_bytes()
            pty_after = fionread_fd(process.child_fd)
            pipe_after = linked_pipe_bytes(process.pid, ssh_pids)
            samples.append({
                "covered": covered_bytes,
                "allocated_payload": allocated_payload,
                "sidecars": sidecar_bytes,
                "pty_before": pty_before,
                "pty_after": pty_after,
                "pipe_before": pipe_before,
                "pipe_after": pipe_after,
                "ssh": len(ssh_pids),
                "healthy": self.lftp._Lftp__last_status_poll_healthy,
                "membership": len(statuses or []),
            })
            time.sleep(0.9)

        self.assertTrue(samples, "no status samples")
        self.assertTrue(all(sample["healthy"] for sample in samples), samples)
        self.assertGreaterEqual(len(samples), 6, samples)
        self.assertTrue(any(sample["membership"] for sample in samples), samples)
        self.assertTrue(any(sample["ssh"] for sample in samples), samples)
        self.assertTrue(any(sample["pipe_before"] or sample["pipe_after"] for sample in samples), samples)
        progress_samples = [
            index for index in range(1, len(samples))
            if samples[index]["covered"] > samples[index - 1]["covered"]
        ]
        self.assertGreaterEqual(len(progress_samples), 2, samples)
        self.assertTrue(
            any(
                pipe_values and sum(pipe_values) < len(pipe_values) * 65536
                for index in progress_samples for pipe_values in (
                    samples[index]["pipe_before"], samples[index]["pipe_after"],
                )
            ),
            samples,
        )
        self.assertGreater(samples[-1]["covered"], samples[0]["covered"], samples)
        if os.environ.get("SEEDSYNC_LFTP_DRAIN_REPORT") == "1":
            print("TERMINAL_DRAIN_REPORT=" + json.dumps([
                {
                    "covered": sample["covered"],
                    "payload_allocated": sample["allocated_payload"],
                    "sidecar_allocated": sample["sidecars"],
                    "pipe_before_total": sum(sample["pipe_before"]),
                    "pipe_after_total": sum(sample["pipe_after"]),
                    "ssh": sample["ssh"],
                    "membership": sample["membership"],
                    "healthy": sample["healthy"],
                }
                for sample in samples
            ], sort_keys=True))
        # A final owner-issued jobs-v remains authoritative after the bounded
        # drain; no separate PTY reader is used by this test.
        final_statuses = self.lftp.status()
        self.assertTrue(final_statuses)
        status_commands = [command for command, status_poll in commands if status_poll]
        self.assertGreaterEqual(len(status_commands), len(samples) + 1)
        self.assertEqual({"jobs -v"}, set(status_commands))
        self.assertTrue(self.lftp._Lftp__last_status_poll_healthy)

    @requires_live_ssh
    def test_queue_file_with_spaces(self):
        self.lftp.rate_limit = 10  # so jobs don't finish right away
        self.lftp.queue("d d", False)
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) > 0:
                break
        self.assertEqual(1, len(statuses))
        self.assertEqual("d d", statuses[0].name)
        self.assertEqual(LftpJobStatus.Type.PGET, statuses[0].type)
        self.assertEqual(LftpJobStatus.State.RUNNING, statuses[0].state)

    @requires_live_ssh
    def test_queue_dir_with_spaces(self):
        self.lftp.rate_limit = 10  # so jobs don't finish right away
        self.lftp.queue("e e", True)
        while True:
            statuses = self.lftp.status()
            if len(statuses) > 0:
                break
        self.assertEqual(1, len(statuses))
        self.assertEqual("e e", statuses[0].name)
        self.assertEqual(LftpJobStatus.Type.MIRROR, statuses[0].type)
        self.assertEqual(LftpJobStatus.State.RUNNING, statuses[0].state)

    @requires_live_ssh
    def test_queue_file_with_unicode(self):
        self.lftp.rate_limit = 10  # so jobs don't finish right away
        self.lftp.queue("üæÒ", False)
        while True:
            statuses = self.lftp.status()
            if len(statuses) > 0:
                break
        self.assertEqual(1, len(statuses))
        self.assertEqual("üæÒ", statuses[0].name)
        self.assertEqual(LftpJobStatus.Type.PGET, statuses[0].type)
        self.assertEqual(LftpJobStatus.State.RUNNING, statuses[0].state)

    @requires_live_ssh
    def test_queue_dir_with_latin(self):
        self.lftp.rate_limit = 100  # so jobs don't finish right away
        self.lftp.queue("latin", True)
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) > 0:
                break
        self.assertEqual(1, len(statuses))
        self.assertEqual("latin", statuses[0].name)
        self.assertEqual(LftpJobStatus.Type.MIRROR, statuses[0].type)
        self.assertEqual(LftpJobStatus.State.RUNNING, statuses[0].state)
        # Download over 100 bytes without errors
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            size_local = statuses[0].total_transfer_state.size_local
            if size_local and size_local > 100:
                break

    @requires_live_ssh
    def test_queue_dir_with_unicode(self):
        self.lftp.rate_limit = 10  # so jobs don't finish right away
        self.lftp.queue("áßç", True)
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) > 0:
                break
        self.assertEqual(1, len(statuses))
        self.assertEqual("áßç", statuses[0].name)
        self.assertEqual(LftpJobStatus.Type.MIRROR, statuses[0].type)
        self.assertEqual(LftpJobStatus.State.RUNNING, statuses[0].state)

    @requires_live_ssh
    def test_queue_num_parallel_jobs(self):
        self.lftp.num_parallel_jobs = 2
        self.lftp.rate_limit = 10  # so jobs don't finish right away
        self.lftp.queue("a", True)
        self.lftp.queue("c", False)
        self.lftp.queue("b", True)
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) > 2:
                break
        self.assertEqual(3, len(statuses))
        # queued jobs
        self.assertEqual("b", statuses[0].name)
        self.assertEqual(LftpJobStatus.Type.MIRROR, statuses[0].type)
        self.assertEqual(LftpJobStatus.State.QUEUED, statuses[0].state)
        # running jobs
        self.assertEqual("a", statuses[1].name)
        self.assertEqual(LftpJobStatus.Type.MIRROR, statuses[1].type)
        self.assertEqual(LftpJobStatus.State.RUNNING, statuses[1].state)
        self.assertEqual("c", statuses[2].name)
        self.assertEqual(LftpJobStatus.Type.PGET, statuses[2].type)
        self.assertEqual(LftpJobStatus.State.RUNNING, statuses[2].state)

    def _interrupt_connecting_transfer(self, *, cancel_all, mirror):
        # Hold the SSH handshake after the real client identifies itself.
        # A RUNNING job is visible, but SFTP cannot have opened any payload.
        self.lftp.exit()
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            listener.settimeout(3)
            self.lftp = Lftp(address="127.0.0.1", port=listener.getsockname()[1],
                             user=self.user, password=None)
            self.lftp.set_base_remote_dir_path(self.remote_dir)
            self.lftp.set_base_local_dir_path(self.local_dir)
            self.lftp.set_verbose_logging(True)
            name = "a" if mirror else "d d"
            self.lftp.queue(name, mirror)
            with listener.accept()[0] as pending:
                pending.settimeout(3)
                self.assertTrue(pending.recv(256).startswith(b"SSH-"))
                job, = self.lftp.status()
                self.assertTrue(self.lftp.last_status_poll_healthy)
                self.assertEqual(name, job.name)
                self.assertEqual(LftpJobStatus.State.RUNNING, job.state)
                self.assertFalse(os.path.exists(os.path.join(self.local_dir, name)))
                if cancel_all:
                    self.lftp.kill_all()
                else:
                    self.assertTrue(self.lftp.kill(name))
                self.assertEqual([], self.lftp.status())
                self.assertTrue(self.lftp.last_status_poll_healthy)
                self.assertEqual(b"", pending.recv(1))

            # Forward the next connection to the fixture SSH server. Use the
            # same terminal to prove a later Queue actually downloads bytes.
            self.lftp.queue("c", False)
            with listener.accept()[0] as peer, socket.create_connection(("127.0.0.1", 22), 3) as server:
                peer.settimeout(3)
                deadline = time.monotonic() + 4
                target = Path(self.local_dir, "c")
                while time.monotonic() < deadline:
                    for current in select.select([peer, server], [], [], 0.02)[0]:
                        data = current.recv(65536)
                        self.assertTrue(data)
                        (server if current is peer else peer).sendall(data)
                    if target.is_file() and target.stat().st_size == 1234:
                        if self.lftp.status() == [] and self.lftp.last_status_poll_healthy:
                            break
                else:
                    self.fail("A fresh Queue did not settle on the interrupted terminal")
                self.assertEqual(Path(self.remote_dir, "c").read_bytes(), target.read_bytes())
                self.lftp.raise_pending_error()
        # tearDown runs normal exit on this same terminal.

    @requires_live_ssh
    @pytest.mark.timeout(12)
    def test_kill_before_mirror_handshake_allows_fresh_queue(self):
        self._interrupt_connecting_transfer(cancel_all=False, mirror=True)

    @requires_live_ssh
    @pytest.mark.timeout(12)
    def test_kill_before_pget_handshake_allows_fresh_queue(self):
        self._interrupt_connecting_transfer(cancel_all=False, mirror=False)

    @requires_live_ssh
    @pytest.mark.timeout(12)
    def test_kill_all_before_handshake_allows_fresh_queue(self):
        self._interrupt_connecting_transfer(cancel_all=True, mirror=True)

    def _wait_for_running_mirror(self, name, job_count, *, download=None):
        # RUNNING includes connecting. Require a real mirror destination
        # and a healthy poll within the same test deadline before cancelling.
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if (self.lftp.last_status_poll_healthy and len(statuses) >= job_count
                    and os.path.isdir(os.path.join(self.local_dir, name))
                    and (download is None or os.path.isfile(os.path.join(self.local_dir, download)))):
                return statuses

    @requires_live_ssh
    def test_kill_all(self):
        self.lftp.num_parallel_jobs = 2
        self.lftp.rate_limit = 10  # so jobs don't finish right away
        self.lftp.queue("a", True)
        self.lftp.queue("c", False)
        self.lftp.queue("b", True)
        statuses = self._wait_for_running_mirror("a", 3)
        self.assertEqual(3, len(statuses))
        self.lftp.kill_all()
        statuses = self.lftp.status()
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) == 0:
                break
        statuses = self.lftp.status()
        self.assertTrue(self.lftp.last_status_poll_healthy)
        self.assertEqual(0, len(statuses))

    @requires_live_ssh
    def test_kill_all_and_queue_again(self):
        self.lftp.num_parallel_jobs = 2
        self.lftp.rate_limit = 10  # so jobs don't finish right away
        self.lftp.queue("a", True)
        self.lftp.queue("c", False)
        self.lftp.queue("b", True)
        statuses = self._wait_for_running_mirror("a", 3)
        self.assertEqual(3, len(statuses))
        self.lftp.kill_all()
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) == 0:
                break
        self.assertTrue(self.lftp.last_status_poll_healthy)
        self.assertEqual(0, len(statuses))
        self.lftp.queue("b", True)
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) > 0:
                break
        self.assertEqual(1, len(statuses))
        self.assertEqual("b", statuses[0].name)
        self.assertEqual(LftpJobStatus.Type.MIRROR, statuses[0].type)
        self.assertEqual(LftpJobStatus.State.RUNNING, statuses[0].state)

    @requires_live_ssh
    def test_kill_queued_job(self):
        self.lftp.rate_limit = 10  # so jobs don't finish right away
        self.lftp.num_parallel_jobs = 1
        self.lftp.queue("a", True)  # this job will run
        self.lftp.queue("b", True)  # this job will queue
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) > 1:
                break
        self.assertEqual(2, len(statuses))
        self.assertEqual("b", statuses[0].name)
        self.assertEqual(LftpJobStatus.State.QUEUED, statuses[0].state)
        self.assertEqual("a", statuses[1].name)
        self.assertEqual(LftpJobStatus.State.RUNNING, statuses[1].state)
        self.assertEqual(True, self.lftp.kill("b"))
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) > 0:
                break
        self.assertEqual(1, len(statuses))
        self.assertEqual("a", statuses[0].name)
        self.assertEqual(LftpJobStatus.State.RUNNING, statuses[0].state)

    @requires_live_ssh
    def test_kill_running_job(self):
        self.lftp.rate_limit = 10  # so jobs don't finish right away
        self.lftp.queue("a", True)
        statuses = self._wait_for_running_mirror("a", 1)
        self.assertEqual(1, len(statuses))
        self.assertEqual("a", statuses[0].name)
        self.assertEqual(LftpJobStatus.State.RUNNING, statuses[0].state)
        self.assertEqual(True, self.lftp.kill("a"))
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) == 0:
                break
        self.assertTrue(self.lftp.last_status_poll_healthy)
        self.assertEqual(0, len(statuses))

    @requires_live_ssh
    def test_kill_missing_job(self):
        self.lftp.rate_limit = 10  # so jobs don't finish right away
        self.lftp.queue("a", True)
        statuses = self._wait_for_running_mirror("a", 1)
        self.assertEqual(1, len(statuses))
        self.assertEqual("a", statuses[0].name)
        self.assertEqual(LftpJobStatus.State.RUNNING, statuses[0].state)
        self.assertEqual(False, self.lftp.kill("b"))
        self.assertEqual(True, self.lftp.kill("a"))
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) == 0:
                break
        self.assertTrue(self.lftp.last_status_poll_healthy)
        self.assertEqual(0, len(statuses))

    @requires_live_ssh
    def test_kill_job_1(self):
        """Queued and running jobs killed one at a time"""
        self.lftp.rate_limit = 10  # so jobs don't finish right away
        self.lftp.num_parallel_jobs = 2
        # 2 jobs running, 3 jobs queued
        self.lftp.queue("a", True)  # running
        self.lftp.queue("d d", False)  # running
        self.lftp.queue("b", True)  # queued
        self.lftp.queue("c", False)  # queued
        self.lftp.queue("e e", True)  # queued

        Q = LftpJobStatus.State.QUEUED
        R = LftpJobStatus.State.RUNNING

        statuses = self._wait_for_running_mirror("a", 5, download="d d")
        self.assertEqual(5, len(statuses))
        self.assertEqual(["b", "c", "e e", "a", "d d"], [s.name for s in statuses])
        self.assertEqual([Q, Q, Q, R, R], [s.state for s in statuses])

        # kill the queued jobs one-by-one
        self.lftp.kill("c")
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) == 4:
                break
        self.assertEqual(4, len(statuses))
        self.assertEqual(["b", "e e", "a", "d d"], [s.name for s in statuses])
        self.assertEqual([Q, Q, R, R], [s.state for s in statuses])
        self.lftp.kill("b")
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) == 3:
                break
        self.assertEqual(3, len(statuses))
        self.assertEqual(["e e", "a", "d d"], [s.name for s in statuses])
        self.assertEqual([Q, R, R], [s.state for s in statuses])
        self.lftp.kill("e e")
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) == 2:
                break
        self.assertEqual(2, len(statuses))
        self.assertEqual(["a", "d d"], [s.name for s in statuses])
        self.assertEqual([R, R], [s.state for s in statuses])
        # kill the running jobs one-by-one
        self.lftp.kill("d d")
        statuses = self.lftp.status()
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) == 1:
                break
        self.assertEqual("a", statuses[0].name)
        self.assertEqual(R, statuses[0].state)
        self.lftp.kill("a")
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) == 0:
                break
        self.assertTrue(self.lftp.last_status_poll_healthy)
        self.assertEqual(0, len(statuses))

    @requires_live_ssh
    def test_queued_and_kill_jobs_1(self):
        """Queued and running jobs killed one at a time"""
        self.lftp.rate_limit = 10  # so jobs don't finish right away
        self.lftp.num_parallel_jobs = 2

        Q = LftpJobStatus.State.QUEUED
        R = LftpJobStatus.State.RUNNING

        # add 3 jobs - a, dd, b
        self.lftp.queue("a", True)
        self.lftp.queue("d d", False)
        self.lftp.queue("b", True)
        statuses = self._wait_for_running_mirror("a", 3, download="d d")
        self.assertEqual(3, len(statuses))
        self.assertEqual(["b", "a", "d d"], [s.name for s in statuses])
        self.assertEqual([Q, R, R], [s.state for s in statuses])

        # remove dd (running)
        self.lftp.kill("d d")
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) == 2:
                break
        self.assertEqual(2, len(statuses))
        self.assertEqual(["a", "b"], [s.name for s in statuses])
        self.assertEqual([R, R], [s.state for s in statuses])

        # remove a (running)
        self.lftp.kill("a")
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) == 1:
                break
        self.assertEqual(1, len(statuses))
        self.assertEqual(["b"], [s.name for s in statuses])
        self.assertEqual([R], [s.state for s in statuses])

        # add 3 jobs - c, ee, a
        self.lftp.queue("c", False)
        self.lftp.queue("e e", True)
        self.lftp.queue("a", True)
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) == 4:
                break
        self.assertEqual(4, len(statuses))
        self.assertEqual(["e e", "a", "b", "c"], [s.name for s in statuses])
        self.assertEqual([Q, Q, R, R], [s.state for s in statuses])

        # remove ee (queued) and b (running)
        self.lftp.kill("e e")
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) == 3:
                break
        self.assertEqual(3, len(statuses))
        self.assertEqual(["a", "b", "c"], [s.name for s in statuses])
        self.assertEqual([Q, R, R], [s.state for s in statuses])
        self.lftp.kill("b")
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) == 2:
                break
        self.assertEqual(2, len(statuses))
        self.assertEqual(["c", "a"], [s.name for s in statuses])
        self.assertEqual([R, R], [s.state for s in statuses])

        # remove all
        self.lftp.kill_all()
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) == 0:
                break
        self.assertTrue(self.lftp.last_status_poll_healthy)
        self.assertEqual(0, len(statuses))

    @requires_live_ssh
    def test_queue_dir_wrong_file_type(self):
        """check that queueing a dir with PGET fails gracefully"""
        self.lftp.queue("a", False)
        self.__assert_invalid_transfer_retires()

    @requires_live_ssh
    def test_queue_file_wrong_file_type(self):
        """check that queueing a file with MIRROR fails gracefully"""
        self.lftp.queue("c", True)
        self.__assert_invalid_transfer_retires()

    @requires_live_ssh
    def test_queue_missing_file(self):
        """check that queueing non-existing file fails gracefully"""
        self.lftp.queue("non-existing-file", False)
        self.__assert_invalid_transfer_retires()

    @requires_live_ssh
    def test_queue_missing_dir(self):
        """check that queueing non-existing directory fails gracefully"""
        self.lftp.queue("non-existing-folder", True)
        self.__assert_invalid_transfer_retires()

    def __assert_invalid_transfer_retires(self):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if self.lftp.status() == []:
                break
            time.sleep(0.025)
        else:
            self.fail("Invalid transfer did not retire")
        self.assertEqual([], self.lftp.status())
        with self.assertRaisesRegex(LftpError, "^Lftp status terminal reported a backend error$"):
            self.lftp.raise_pending_error()

    @requires_live_ssh
    def test_password_auth(self):
        # exit the default instance
        self.lftp.exit()

        self.lftp = Lftp(address=self.host, port=self.port, user=self.user, password=self.password)
        self.lftp.set_base_remote_dir_path(self.remote_dir)
        self.lftp.set_base_local_dir_path(self.local_dir)
        self.lftp.set_verbose_logging(True)

        # Disable key-based auth
        program = self.lftp.sftp_connect_program
        program = program[:-1]  # remove the end double-quote
        program += " -oPubkeyAuthentication=no\""
        self.lftp.sftp_connect_program = program

        self.lftp.queue("a", True)
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) > 0:
                break
        self.assertEqual(1, len(statuses))
        self.assertEqual("a", statuses[0].name)
        self.assertEqual(LftpJobStatus.Type.MIRROR, statuses[0].type)
        self.assertEqual(LftpJobStatus.State.RUNNING, statuses[0].state)

        # Wait for empty status
        while True:
            statuses = self.lftp.status()
            self.lftp.raise_pending_error()
            if len(statuses) == 0:
                break
        self.lftp.raise_pending_error()

    @pytest.mark.timeout(15)
    @requires_live_ssh
    def test_error_bad_password(self):
        # exit the default instance
        self.lftp.exit()

        self.lftp = Lftp(address=self.host, port=self.port, user=self.user, password="wrong password")
        self.lftp.set_base_remote_dir_path(self.remote_dir)
        self.lftp.set_base_local_dir_path(self.local_dir)
        self.lftp.set_verbose_logging(True)
        self.lftp.rate_limit = 10  # so jobs don't finish right away

        # Disable key-based auth
        program = self.lftp.sftp_connect_program
        program = program[:-1]  # remove the end double-quote
        program += " -oPubkeyAuthentication=no\""
        self.lftp.sftp_connect_program = program

        self.lftp.queue("a", True)
        while True:
            statuses = self.lftp.status()
            if len(statuses) > 0:
                break
        self.assertEqual(1, len(statuses))
        self.assertEqual("a", statuses[0].name)
        self.assertEqual(LftpJobStatus.Type.MIRROR, statuses[0].type)
        self.assertEqual(LftpJobStatus.State.RUNNING, statuses[0].state)

        self.__assert_invalid_transfer_retires()

    def test_docker_runtime_user_ssh_config_guardrail(self):
        repo_root = None
        dockerfile_relpath = Path("src/docker/build/docker-image/Dockerfile")
        for base_path in Path(__file__).resolve().parents:
            candidate = base_path / dockerfile_relpath
            if candidate.is_file() and (base_path / "Makefile").is_file():
                repo_root = base_path
                break

        if repo_root is None:
            self.skipTest("Runtime Dockerfile is unavailable in this test layout; skipping SSH guardrail assertions.")

        dockerfile = repo_root / dockerfile_relpath
        contents = dockerfile.read_text(encoding="utf-8")
        entrypoint = repo_root / Path("src/docker/build/docker-image/entrypoint.sh")
        entrypoint_contents = entrypoint.read_text(encoding="utf-8")
        compose = repo_root / Path("compose.local.yml")
        compose_contents = compose.read_text(encoding="utf-8")

        self.assertIn("mkdir -p /home/seedsync/.ssh", contents)
        self.assertIn("StrictHostKeyChecking accept-new", contents)
        self.assertIn("chmod 600 /home/seedsync/.ssh/config", contents)
        self.assertIn("mkdir /staging", contents)
        self.assertIn("chown seedsync:seedsync /staging", contents)
        final_stage_marker = "FROM seedsync_run_python AS seedsync_run\n"
        self.assertEqual(contents.count(final_stage_marker), 1)
        final_stage = contents.split(final_stage_marker, 1)[1]
        self.assertNotIn("ARG SEEDSYNC_DEBUG_AUTHORITY_TIMEOUT_SECS", final_stage)
        self.assertNotIn("ENV INCOMING_RECOVERY_EXPERIMENTAL_AUTHORITY_TIMEOUT_SECS", final_stage)
        self.assertIn('VOLUME [ "/config", "/downloads" ]', contents)
        self.assertNotIn("--bootstrap-default-config", contents)
        self.assertIn('ENTRYPOINT [ "/scripts/entrypoint.sh" ]', final_stage)
        self.assertIn("        tini \\", contents)
        self.assertIn(
            'exec setpriv --reuid="$USER_ID" --regid="$GROUP_ID" --clear-groups -- tini -g -- bash -lc '
            "'set -euo pipefail; bootstrap_default_config; exec \"$@\"'",
            entrypoint_contents,
        )
        self.assertNotIn("setup_default_config.sh", contents)
        self.assertNotIn("run_as_user", contents)
        self.assertNotIn("/usr/local/sbin/ssh", contents)
        self.assertNotIn("/usr/local/sbin/scp", contents)
        self.assertIn('SETTINGS_FILE="${CONFIG_DIR}/settings.cfg"', entrypoint_contents)
        self.assertIn('SCRIPT_PATH="/app/python/seedsync.py"', entrypoint_contents)
        self.assertIn('DEFAULT_LOCAL_PATH="/downloads/"', entrypoint_contents)
        self.assertIn(
            'DEFAULT_BROWSER_HANDOVER_RECOVERY_VERSION="${SEEDSYNC_BROWSER_HANDOVER_RECOVERY_VERSION:-}"',
            entrypoint_contents,
        )
        self.assertIn("ensure_ssh_host_key_config()", entrypoint_contents)
        self.assertIn('safe_chown "home SSH config" "${ssh_config}"', entrypoint_contents)
        self.assertIn("unset BASH_ENV ENV", entrypoint_contents)
        self.assertLess(
            entrypoint_contents.index('SETTINGS_FILE="${CONFIG_DIR}/settings.cfg"'),
            entrypoint_contents.index("bootstrap_default_config()"),
        )
        self.assertLess(
            entrypoint_contents.index('SCRIPT_PATH="/app/python/seedsync.py"'),
            entrypoint_contents.index("bootstrap_default_config()"),
        )
        self.assertLess(
            entrypoint_contents.index(
                'DEFAULT_BROWSER_HANDOVER_RECOVERY_VERSION="${SEEDSYNC_BROWSER_HANDOVER_RECOVERY_VERSION:-}"'
            ),
            entrypoint_contents.index("bootstrap_default_config()"),
        )
        self.assertLess(
            entrypoint_contents.index("ensure_ssh_host_key_config()"),
            entrypoint_contents.index("unset BASH_ENV ENV"),
        )
        self.assertIn("bootstrap_default_config()", entrypoint_contents)
        self.assertIn('local ssh_config="${USER_HOME}/.ssh/config"', entrypoint_contents)
        self.assertIn("if [ ! -f \"${ssh_config}\" ]; then", entrypoint_contents)
        self.assertIn("elif ! grep -Eq '^[[:space:]]*StrictHostKeyChecking[[:space:]]+' \"${ssh_config}\"; then", entrypoint_contents)
        self.assertIn('printf \'\\n%s\\n\' "StrictHostKeyChecking accept-new" >> "${ssh_config}"', entrypoint_contents)
        self.assertIn('safe_chown "home SSH config" "${ssh_config}"', entrypoint_contents)
        self.assertNotIn('printf \'%s\\n\' "StrictHostKeyChecking accept-new" > "${USER_HOME}/.ssh/config"', entrypoint_contents)
        self.assertNotIn("required_runtime_roots()", entrypoint_contents)
        self.assertNotIn("PathPairManager", entrypoint_contents)
        self.assertNotIn("prepare_required_runtime_root()", entrypoint_contents)
        self.assertNotIn("check_writable_path \"$DOWNLOADS_DIR\"", entrypoint_contents)
        self.assertIn('safe_chown "downloads directory" "$DOWNLOADS_DIR"', entrypoint_contents)
        self.assertIn('safe_chown "staging directory" /staging', entrypoint_contents)
        self.assertIn("prepare_config_root()", entrypoint_contents)
        self.assertIn("os.O_DIRECTORY | os.O_NOFOLLOW", entrypoint_contents)
        self.assertIn("os.fchown(root_fd, uid, gid)", entrypoint_contents)
        self.assertIn("os.fchmod(root_fd, 0o700)", entrypoint_contents)
        self.assertIn("revoked_mode = 0o500 if legacy_mode else 0", entrypoint_contents)
        self.assertIn("os.fchmod(root_fd, revoked_mode)", entrypoint_contents)
        self.assertIn("require_revoked_root_state", entrypoint_contents)
        self.assertIn("require_admitted_root_owner", entrypoint_contents)
        self.assertIn("stat.S_IMODE(root_info.st_mode) & 0o022", entrypoint_contents)
        self.assertIn("SEEDSYNC_CONFIG_ROOT_TEST_DELAY_SECONDS", entrypoint_contents)
        self.assertIn("require_same_directory_identity", entrypoint_contents)
        self.assertIn("info.st_nlink != 1", entrypoint_contents)
        self.assertIn("os.fchown(file_fd, uid, gid)", entrypoint_contents)
        self.assertIn("require_same_regular_identity", entrypoint_contents)
        self.assertIn('re.sub(r"\\\\([0-7]{3})"', entrypoint_contents)
        self.assertIn("validate_tree(root_fd, root_info.st_dev)", entrypoint_contents)
        self.assertIn("repair_tree(root_fd, root_info.st_dev)", entrypoint_contents)
        self.assertLess(
            entrypoint_contents.index("require_admitted_root_owner(root_info)"),
            entrypoint_contents.index("os.fchmod(root_fd, revoked_mode)"),
        )
        self.assertLess(
            entrypoint_contents.index("require_revoked_root_state(root_fd, root_info, root_info.st_uid, root_info.st_gid, revoked_mode, \"after access revocation\")"),
            entrypoint_contents.index("validate_tree(root_fd, root_info.st_dev)"),
        )
        self.assertIn('LEGACY_NONROOT_MODE=1', entrypoint_contents)
        self.assertIn("configure_legacy_nss_identity()", entrypoint_contents)
        self.assertIn('export NSS_WRAPPER_PASSWD="$passwd_file"', entrypoint_contents)
        self.assertIn('export NSS_WRAPPER_GROUP="$group_file"', entrypoint_contents)
        self.assertIn('libnss_wrapper.so', entrypoint_contents)
        self.assertIn('legacy_unraid_filesystem = "fuse.shfs"', entrypoint_contents)
        self.assertIn('PUID/PGID must match Docker --user', entrypoint_contents)
        self.assertIn('mode_label = "legacy-nonroot" if legacy_mode else "strict"', entrypoint_contents)
        self.assertIn('export TMPDIR="$RUNTIME_TMP_DIR"', entrypoint_contents)
        self.assertIn('safe_chown_recursive "runtime temporary directory" "$RUNTIME_TMP_DIR"', entrypoint_contents)
        self.assertIn('if [ "${1:-}" = "--prepare-config-root" ]; then', entrypoint_contents)
        self.assertLess(
            entrypoint_contents.index('if [ "${1:-}" = "--prepare-config-root" ]; then'),
            entrypoint_contents.index('mkdir -p "$CONFIG_DIR"'),
        )
        self.assertNotIn('safe_chown_recursive "config directory"', entrypoint_contents)
        entrypoint_contract = repo_root / "src/docker/test/entrypoint_config_contract.sh"
        self.assertTrue(entrypoint_contract.is_file())
        path_pair_roots_contract = repo_root / "src/docker/test/entrypoint_path_pair_roots_contract.sh"
        self.assertTrue(path_pair_roots_contract.is_file())
        path_pair_roots_contract_contents = path_pair_roots_contract.read_text(encoding="utf-8")
        self.assertIn("no-downloads", path_pair_roots_contract_contents)
        self.assertIn("legacy-downloads", path_pair_roots_contract_contents)
        self.assertIn("timeout 30s docker run", path_pair_roots_contract_contents)
        contract_contents = entrypoint_contract.read_text(encoding="utf-8")
        self.assertIn("chmod 0777", contract_contents)
        self.assertIn("windows-drvfs-negative", contract_contents)
        self.assertIn("root-link-negative", contract_contents)
        self.assertIn("root-file-negative", contract_contents)
        self.assertIn("nested-link-negative", contract_contents)
        self.assertIn("nested-mount-negative", contract_contents)
        self.assertIn("space-mountinfo", contract_contents)
        self.assertIn("hard-link-negative", contract_contents)
        self.assertIn("runtime-owner-idempotence", contract_contents)
        self.assertIn("wrong-owner-negative", contract_contents)
        self.assertIn("unsafe-root-config", contract_contents)
        self.assertIn("unsafe-runtime-config", contract_contents)
        self.assertIn("legacy-nonroot-first", contract_contents)
        self.assertIn("pwd.getpwuid(os.getuid())", contract_contents)
        self.assertIn("['ssh', '-G', 'example.invalid']", contract_contents)
        self.assertIn("legacy-nonroot-id-mismatch", contract_contents)
        self.assertIn("legacy-nonroot-wrong-owner-negative", contract_contents)
        self.assertIn("barrier-attacker", contract_contents)
        self.assertIn("POSIX_VOLUME", contract_contents)
        self.assertIn('mktemp "$path/.seedsync_write_test.XXXXXX"', entrypoint_contents)
        self.assertIn('rm -f -- "$test_file"', entrypoint_contents)
        self.assertNotIn('local test_file="${path}/.seedsync_write_test"', entrypoint_contents)
        self.assertNotIn("touch '$test_file' && rm '$test_file'", entrypoint_contents)
        self.assertNotIn("if mountpoint -q /staging 2>/dev/null; then", entrypoint_contents)
        self.assertIn("ERROR: invalid UMASK value", entrypoint_contents)
        self.assertNotIn("setup_default_config.sh", compose_contents)
        self.assertIn("set_general_option config_api_redact_remote_details False", compose_contents)
        self.assertNotIn("trusted_browser_bootstrap_remote_addrs", compose_contents)
        self.assertIn("remote_python_path = python3", compose_contents)



class TestQueueLifecycleLftpBreadcrumbs(unittest.TestCase):
    def test_queue_success_and_status_health_share_callback_path(self):
        lftp = TestLftp._build_status_poll_test_lftp()
        records = []
        recorder = lambda event, fields: records.append((event, fields))

        lftp.queue("private.bin", False, diagnostic_recorder=recorder)
        self.assertEqual([], lftp.status(diagnostic_recorder=recorder))

        queue_records = [fields for event, fields in records if fields.get("command_kind") == "queue"]
        status_records = [fields for event, fields in records if fields.get("command_kind") == "status"]
        self.assertEqual(1, len(queue_records))
        self.assertEqual("success", queue_records[0]["command_outcome"])
        self.assertEqual(1, len(status_records))
        self.assertEqual("healthy", status_records[0]["status_health"])

    def test_queue_prompt_timeout_is_forwarded_without_exact_gate(self):
        lftp = TestLftp._build_status_poll_test_lftp()
        lftp._Lftp__process.expect.side_effect = pexpect.exceptions.TIMEOUT("prompt timeout")
        records = []

        lftp.queue("private.bin", False, diagnostic_recorder=lambda event, fields: records.append((event, fields)))

        queue_records = [fields for event, fields in records if fields.get("command_kind") == "queue"]
        self.assertEqual(1, len(queue_records))
        self.assertEqual("prompt_timeout", queue_records[0]["command_outcome"])
        self.assertEqual("timeout", queue_records[0]["classification"])

    def test_queue_eof_and_backend_error_are_forwarded(self):
        cases = (
            (pexpect.exceptions.EOF("terminal eof"), None, "eof", "eof"),
            (None, "Login failed: backend", "error", "command_error"),
        )
        for expect_side_effect, before, expected_outcome, expected_classification in cases:
            with self.subTest(expected_outcome=expected_outcome):
                lftp = TestLftp._build_status_poll_test_lftp()
                if expect_side_effect is not None:
                    lftp._Lftp__process.expect.side_effect = expect_side_effect
                else:
                    lftp._Lftp__process.before = before
                records = []
                if expected_outcome == "eof":
                    with self.assertRaises(LftpError):
                        lftp.queue(
                            "private.bin", False,
                            diagnostic_recorder=lambda event, fields: records.append((event, fields)),
                        )
                else:
                    lftp.queue(
                        "private.bin", False,
                        diagnostic_recorder=lambda event, fields: records.append((event, fields)),
                    )
                queue_records = [
                    fields for event, fields in records if fields.get("command_kind") == "queue"
                ]
                self.assertEqual(1, len(queue_records))
                self.assertEqual(expected_outcome, queue_records[0]["command_outcome"])
                self.assertEqual(expected_classification, queue_records[0]["classification"])

    def test_mirror_keeps_measured_sibling_bytes_across_rounded_headers(self):
        client = TestLftp._build_status_poll_test_lftp()
        client._Lftp__job_status_parser = LftpJobStatusParser()

        def sample(received, first):
            lines = [
                "jobs -v", "[0] queue (sftp://someone:@localhost)", "sftp://someone:@localhost/remote",
                "Queue is running.", "[2] mirror -c /remote/set /local/  -- 3.2G/4.3G (73%) 5.0 MiB/s",
            ]
            if first:
                lines += ["\\transfer `a'", "`a', got 1310000000 of 1342177280 (97%)"]
            lines += ["\\transfer `b'", f"`b', got {received} of 2900000000 (63%)"]
            with patch.object(client, "_Lftp__run_command", return_value="\n".join(lines) + "\n"):
                row, = client.status()
            return row.total_transfer_state.size_local

        self.assertEqual(3130000000, sample(1820000000, True))
        self.assertEqual(3140000000, sample(1830000000, False))
        self.assertEqual(3150000000, sample(1840000000, False))

    def test_status_without_callback_does_not_collect_observation(self):
        lftp = TestLftp._build_status_poll_test_lftp()
        self.assertEqual([], lftp.status())
        self.assertEqual({}, lftp.incoming_recovery_last_status_observation)


class TestTerminalErrorDelivery(unittest.TestCase):
    failure = b"pget: Access failed: No such file (/private/missing)\r\n[0] Done (queue (sftp://host))"

    def assert_safe_failure(self, client):
        with self.assertRaisesRegex(LftpError, "^Lftp status terminal reported a backend error$"):
            client.raise_pending_error()
        client.raise_pending_error()
        self.assertNotIn("/private/missing", str(client.logger.mock_calls))

    def test_async_error_in_queue_reply_uses_the_same_pending_error(self):
        client = TestLftp._build_status_poll_test_lftp()
        client._Lftp__log_command_output = True
        client._Lftp__process.before = self.failure
        client.queue("sample", False)
        self.assert_safe_failure(client)
        self.assertEqual(1, client._Lftp__process.expect.call_count)

    def test_denial_after_status_send_keeps_actionable_issue_only(self):
        client = TestLftp._build_status_poll_test_lftp()
        client._Lftp__process.before = b"pget: Access failed: Permission denied (/private/missing)"
        self.assertEqual([], client.status())
        self.assertFalse(client.last_status_poll_healthy)
        self.assertEqual("source_read_denied", client.last_transfer_issue.code)
        self.assertNotIn("/private/missing", repr(client.last_transfer_issue))
        self.assert_safe_failure(client)

    def test_errors_in_status_replies_never_establish_idle(self):
        for grace in (False, True):
            with self.subTest(grace=grace):
                client = TestLftp._build_status_poll_test_lftp()
                client._Lftp__status_poll_needs_connection_grace = grace
                process = client._Lftp__process

                def reply(command):
                    process.before = self.failure if process.send.call_count > int(grace) else b""

                process.send.side_effect = reply
                self.assertEqual([], client.status())
                self.assertEqual(1 + int(grace), process.send.call_count)
                self.assertFalse(client.last_status_poll_healthy)
                self.assertEqual("command_error", client.last_status_poll_failure_reason)
                self.assertEqual(int(grace), client._Lftp__job_status_parser.parse.call_count)
                self.assert_safe_failure(client)
                process.send.side_effect = None
                process.before = b""
                self.assertEqual([], client.status())
                self.assertTrue(client.last_status_poll_healthy)
                self.assertIsNone(client.last_status_poll_failure_reason)


class TestLftpPromptClassification(unittest.TestCase):
    @patch("lftp.lftp.pexpect.spawn", create=True)
    def test_init_raises_lftp_error_on_ssh_host_key_prompt_timeout(self, spawn):
        process = MagicMock()
        process.before = (
            b"The authenticity of host 'localhost (127.0.0.1)' can't be established.\n"
            b"Are you sure you want to continue connecting (yes/no/[fingerprint])? "
        )
        process.expect.side_effect = pexpect.exceptions.TIMEOUT("timeout")
        spawn.return_value = process

        with self.assertRaises(LftpError) as ctx:
            Lftp(address="localhost", port=22, user="seedsynctest", password=None)

        self.assertIn("SSH host-key prompt", str(ctx.exception))

    @patch("lftp.lftp.pexpect.spawn", create=True)
    def test_init_propagates_generic_startup_timeout(self, spawn):
        process = MagicMock()
        process.before = b"some harmless startup output"
        process.expect.side_effect = pexpect.exceptions.TIMEOUT("timeout")
        spawn.return_value = process

        with self.assertRaises(pexpect.exceptions.TIMEOUT):
            Lftp(address="localhost", port=22, user="seedsynctest", password=None)

    @patch("lftp.lftp.pexpect.spawn", create=True)
    def test_init_sets_short_pget_save_status_interval(self, spawn):
        process = MagicMock()
        process.isalive.return_value = True
        process.expect.return_value = None
        spawn.return_value = process

        with patch.dict(os.environ, {}, clear=True):
            Lftp(address="localhost", port=22, user="seedsynctest", password=None)

        self.assertEqual(
            [
                call('set cmd:at-exit "kill all"'),
                call("set cmd:save-rl-history false"),
                call("set cmd:save-cwd-history false"),
                call("set sftp:auto-confirm 1"),
                call("set -a | grep sftp:connect-program"),
                call("set pget:save-status 0.25"),
            ],
            process.sendline.call_args_list
        )
        self.assertEqual(7, process.expect.call_count)

    @patch("lftp.lftp.pexpect.spawn", create=True)
    def test_init_disables_pty_command_echo_at_spawn(self, spawn):
        process = MagicMock()
        process.isalive.return_value = True
        process.expect.return_value = None
        spawn.return_value = process

        Lftp(address="localhost", port=22, user="seedsynctest", password=None)

        self.assertFalse(process.setecho.called)
        self.assertFalse(spawn.call_args.kwargs["echo"])

    @patch("lftp.lftp.pexpect.spawn", create=True)
    def test_init_preserves_env_while_forcing_wide_columns(self, spawn):
        process = MagicMock()
        process.isalive.return_value = True
        process.expect.return_value = None
        spawn.return_value = process

        with patch.dict(os.environ, {"EXISTING": "keep"}, clear=True):
            Lftp(address="localhost", port=22, user="seedsynctest", password=None)

        self.assertEqual(
            {
                "EXISTING": "keep",
                "COLUMNS": "10000",
            },
            spawn.call_args.kwargs["env"],
        )

    @patch("lftp.lftp.pexpect.spawn", create=True)
    def test_init_sets_permissions_override_when_umask_is_valid(self, spawn):
        process = MagicMock()
        process.isalive.return_value = True
        process.expect.return_value = None
        spawn.return_value = process

        with patch.dict(os.environ, {"UMASK": "022"}, clear=True):
            Lftp(address="localhost", port=22, user="seedsynctest", password=None)

        self.assertEqual(
            [
                call('set cmd:at-exit "kill all"'),
                call("set cmd:save-rl-history false"),
                call("set cmd:save-cwd-history false"),
                call("set sftp:auto-confirm 1"),
                call("set -a | grep sftp:connect-program"),
                call("set sftp:set-permissions false"),
                call("set pget:save-status 0.25"),
            ],
            process.sendline.call_args_list
        )
        self.assertEqual(8, process.expect.call_count)

    @patch("lftp.lftp.pexpect.spawn", create=True)
    def test_init_skips_permissions_override_when_umask_is_invalid_or_whitespace(self, spawn):
        for umask_value in ("+022", "-022", "0o22", " 022", "022 ", "022\n", " "):
            with self.subTest(umask_value=umask_value):
                process = MagicMock()
                process.isalive.return_value = True
                process.expect.return_value = None
                spawn.return_value = process

                with patch.dict(os.environ, {"UMASK": umask_value}, clear=True):
                    Lftp(address="localhost", port=22, user="seedsynctest", password=None)

                self.assertEqual(
                    [
                        call('set cmd:at-exit "kill all"'),
                        call("set cmd:save-rl-history false"),
                        call("set cmd:save-cwd-history false"),
                        call("set sftp:auto-confirm 1"),
                        call("set -a | grep sftp:connect-program"),
                        call("set pget:save-status 0.25"),
                    ],
                    process.sendline.call_args_list
                )
                self.assertNotIn(call("set sftp:set-permissions false"), process.sendline.call_args_list)
                self.assertEqual(7, process.expect.call_count)

    def test_sftp_setup_preserves_a_custom_connection_program(self):
        client = Lftp.__new__(Lftp)
        custom = 'set sftp:connect-program "ssh -a -x -i custom-key"'
        with patch.object(client, "_Lftp__run_command", return_value=custom) as run:
            client._Lftp__setup_sftp()
        self.assertIn(call("set -a | grep sftp:connect-program", require_prompt_ready=False), run.call_args_list)
        self.assertFalse(any(c.args[0].startswith("set sftp:connect-program ") for c in run.call_args_list))

    def test_set_skips_prompt_readiness_probe(self):
        lftp = Lftp.__new__(Lftp)
        lftp.logger = MagicMock()
        lftp._Lftp__expect_pattern = "prompt>"
        lftp._Lftp__timeout = 30
        lftp._Lftp__log_command_output = False
        lftp._Lftp__pending_error = None
        lftp._Lftp__last_command_timed_out = False
        process = MagicMock()
        process.isalive.return_value = True
        process.before = b""
        process.after = b"prompt>"
        process.expect.return_value = None
        lftp._Lftp__process = process

        lftp._Lftp__set("cmd:at-exit", "\"kill all\"")

        process.sendline.assert_called_once_with('set cmd:at-exit "kill all"')
        process.expect.assert_called_once_with("prompt>", timeout=30)

    def test_run_command_raises_lftp_error_on_ssh_host_key_prompt_timeout(self):
        lftp = Lftp.__new__(Lftp)
        lftp.logger = MagicMock()
        lftp._Lftp__expect_pattern = "prompt>"
        lftp._Lftp__timeout = 30
        lftp._Lftp__log_command_output = False
        lftp._Lftp__pending_error = None
        process = MagicMock()
        process.isalive.return_value = True
        process.before = (
            b"The authenticity of host 'localhost (127.0.0.1)' can't be established.\n"
            b"Are you sure you want to continue connecting (yes/no/[fingerprint])? "
        )
        process.after = pexpect.TIMEOUT
        process.expect.side_effect = pexpect.exceptions.TIMEOUT("timeout")
        lftp._Lftp__process = process

        with self.assertRaises(LftpError) as ctx:
            lftp._Lftp__run_command("ls")

        self.assertIn("SSH host-key prompt", str(ctx.exception))
        lftp.logger.warning.assert_not_called()

    def test_run_command_raises_lftp_error_on_ssh_host_key_prompt_timeout_during_error_recovery(self):
        lftp = Lftp.__new__(Lftp)
        lftp.logger = MagicMock()
        lftp._Lftp__expect_pattern = "prompt>"
        lftp._Lftp__timeout = 30
        lftp._Lftp__log_command_output = False
        lftp._Lftp__pending_error = None
        process = MagicMock()
        process.isalive.return_value = True
        process.after = pexpect.TIMEOUT

        call_count = {"value": 0}

        def expect_side_effect(*args, **kwargs):
            call_count["value"] += 1
            if call_count["value"] == 1:
                return None
            if call_count["value"] == 2:
                process.before = b"mirror: Access failed"
                return None
            process.before = (
                b"The authenticity of host 'localhost (127.0.0.1)' can't be established.\n"
                b"Are you sure you want to continue connecting (yes/no/[fingerprint])? "
            )
            raise pexpect.exceptions.TIMEOUT("timeout")

        process.expect.side_effect = expect_side_effect
        lftp._Lftp__process = process

        with self.assertRaises(LftpError) as ctx:
            lftp._Lftp__run_command("mirror")

        self.assertIn("SSH host-key prompt", str(ctx.exception))
        self.assertEqual("mirror: Access failed", lftp._Lftp__pending_error)
        lftp.logger.warning.assert_not_called()

    def test_run_command_strips_bracketed_paste_toggle_lines(self):
        lftp = Lftp.__new__(Lftp)
        lftp.logger = MagicMock()
        lftp._Lftp__expect_pattern = "prompt>"
        lftp._Lftp__timeout = 30
        lftp._Lftp__log_command_output = False
        lftp._Lftp__pending_error = None
        process = MagicMock()
        process.isalive.return_value = True
        process.before = (
            b"\x1b[?2004h\n"
            b"jobs -v\n"
            b"\x1b[?2004l\n"
            b"[0] queue (sftp://someone:@localhost)\n"
            b"sftp://someone:@localhost/home/someone\n"
            b"Queue is stopped.\n"
        )
        process.after = b"prompt>"
        process.expect.return_value = None
        lftp._Lftp__process = process

        output = lftp._Lftp__run_command("jobs -v")

        self.assertNotIn("\x1b[?2004h", output)
        self.assertNotIn("\x1b[?2004l", output)
        self.assertIn("[0] queue (sftp://someone:@localhost)", output)

    def test_status_ignores_nine_parser_errors_then_raises_on_tenth(self):
        lftp = TestLftp._build_status_poll_test_lftp()
        lftp._Lftp__job_status_parser.parse.side_effect = LftpJobStatusParserError("boom")

        for _ in range(9):
            statuses = lftp.status()
            self.assertIsNone(statuses)

        self.assertEqual(9, lftp._Lftp__consecutive_status_errors)

        with self.assertRaises(LftpJobStatusParserError):
            lftp.status()

        self.assertEqual(10, lftp._Lftp__consecutive_status_errors)

    def test_status_connection_grace_retry_raises_on_tenth_parser_error(self):
        lftp = TestLftp._build_status_poll_test_lftp()
        lftp._Lftp__job_status_parser.parse.side_effect = LftpJobStatusParserError("boom")
        lftp._Lftp__consecutive_status_errors = 8
        lftp._Lftp__status_poll_needs_connection_grace = True

        with self.assertRaises(LftpJobStatusParserError):
            lftp.status()

        self.assertEqual(10, lftp._Lftp__consecutive_status_errors)
        self.assertEqual(2, lftp._Lftp__job_status_parser.parse.call_count)
        self.assertEqual(2, lftp._Lftp__process.send.call_count)

class TestLftpKillPathMatching(unittest.TestCase):
    def test_kill_matches_nested_pget_temp_target_by_containing_staging_directory(self):
        lftp = TestLftp._build_test_lftp()
        status = LftpJobStatus(
            job_id=12,
            job_type=LftpJobStatus.Type.PGET,
            state=LftpJobStatus.State.RUNNING,
            name="release/nested/movie.mkv",
            flags="-c",
            remote_path="/remote/downloads/release/nested/movie.mkv",
            local_path="/downloads/incomplete/release/nested/movie.mkv.lftp"
        )
        lftp.status = MagicMock(return_value=[status])

        killed = lftp.kill(
            "release/nested/movie.mkv",
            remote_path="/remote/downloads/release/nested/movie.mkv",
            local_path="/downloads/incomplete/release/nested",
        )

        self.assertTrue(killed)
        lftp._Lftp__run_command.assert_called_once_with(
            "kill 12",
            require_prompt_ready=False,
            low_latency=True,
        )

    def test_kill_matches_running_pget_job_by_staging_root(self):
        lftp = TestLftp._build_test_lftp()
        status = LftpJobStatus(
            job_id=11,
            job_type=LftpJobStatus.Type.PGET,
            state=LftpJobStatus.State.RUNNING,
            name="stop-repro-7g.bin",
            flags="-c",
            remote_path="/remote/downloads/stop-repro-7g.bin",
            local_path="/downloads/incomplete/stop-repro-7g.bin.lftp"
        )
        lftp.status = MagicMock(return_value=[status])

        killed = lftp.kill(
            "stop-repro-7g.bin",
            remote_path="/remote/downloads",
            local_path="/downloads/incomplete"
        )

        self.assertTrue(killed)
        lftp._Lftp__run_command.assert_called_once_with(
            "kill 11",
            require_prompt_ready=False,
            low_latency=True,
        )

    def test_kill_removes_all_matching_running_jobs(self):
        lftp = TestLftp._build_test_lftp()
        lftp._Lftp__path_is_within = MagicMock(return_value=True)
        status_1 = LftpJobStatus(
            job_id=3,
            job_type=LftpJobStatus.Type.PGET,
            state=LftpJobStatus.State.RUNNING,
            name="dup.bin",
            flags="-c",
            remote_path="/remote/downloads/dup.bin",
            local_path="/local/incomplete/dup.bin.lftp"
        )
        status_2 = LftpJobStatus(
            job_id=4,
            job_type=LftpJobStatus.Type.PGET,
            state=LftpJobStatus.State.RUNNING,
            name="dup.bin",
            flags="-c",
            remote_path="/remote/downloads/dup.bin",
            local_path="/local/incomplete/dup.bin.lftp"
        )
        lftp.status = MagicMock(return_value=[status_1, status_2])

        killed = lftp.kill(
            "dup.bin",
            remote_path="/remote/downloads",
            local_path="/local/incomplete"
        )

        self.assertTrue(killed)
        self.assertEqual(
            [("kill 3",), ("kill 4",)],
            [call.args for call in lftp._Lftp__run_command.call_args_list]
        )
        self.assertEqual(1, lftp.status.call_count)
        self.assertTrue(all(call.kwargs == {
            "require_prompt_ready": False,
            "low_latency": True,
        } for call in lftp._Lftp__run_command.call_args_list))

    def test_kill_does_not_retry_nonmatching_nonempty_status(self):
        lftp = TestLftp._build_test_lftp()
        other_status = LftpJobStatus(
            job_id=99,
            job_type=LftpJobStatus.Type.PGET,
            state=LftpJobStatus.State.RUNNING,
            name="other.bin",
            flags="-c",
            remote_path="/remote/downloads/other.bin",
            local_path="/local/incomplete/other.bin.lftp"
        )
        lftp.status = MagicMock(return_value=[other_status])

        with patch("lftp.lftp.time.sleep") as sleep:
            killed = lftp.kill("rc")

        self.assertFalse(killed)
        self.assertEqual(1, lftp.status.call_count)
        sleep.assert_not_called()
        lftp._Lftp__run_command.assert_not_called()

    def test_kill_stops_when_matching_jobs_do_not_converge(self):
        lftp = TestLftp._build_test_lftp()
        lftp._Lftp__path_is_within = MagicMock(return_value=True)
        stuck_status = LftpJobStatus(
            job_id=3,
            job_type=LftpJobStatus.Type.PGET,
            state=LftpJobStatus.State.RUNNING,
            name="dup.bin",
            flags="-c",
            remote_path="/remote/downloads/dup.bin",
            local_path="/local/incomplete/dup.bin.lftp"
        )
        lftp.status = MagicMock(side_effect=[
            [stuck_status],
            [stuck_status]
        ])

        killed = lftp.kill(
            "dup.bin",
            remote_path="/remote/downloads",
            local_path="/local/incomplete"
        )

        self.assertTrue(killed)
        lftp._Lftp__run_command.assert_called_once_with(
            "kill 3",
            require_prompt_ready=False,
            low_latency=True,
        )
        self.assertEqual(1, lftp.status.call_count)

    def test_kill_retries_empty_status_before_giving_up(self):
        lftp = TestLftp._build_test_lftp()
        status = LftpJobStatus(
            job_id=11,
            job_type=LftpJobStatus.Type.PGET,
            state=LftpJobStatus.State.RUNNING,
            name="rc",
            flags="-c",
            remote_path="/remote/rc",
            local_path="/local/incomplete/rc.lftp"
        )
        polls = iter([
            ([], False),
            ([status], True),
        ])

        def status_side_effect():
            statuses, healthy = next(polls)
            lftp._Lftp__last_status_poll_healthy = healthy
            return statuses

        lftp.status = MagicMock(side_effect=status_side_effect)

        with patch("lftp.lftp.time.sleep") as sleep:
            killed = lftp.kill("rc")

        self.assertTrue(killed)
        self.assertEqual(2, lftp.status.call_count)
        sleep.assert_called_once_with(0.05)
        lftp._Lftp__run_command.assert_called_once_with(
            "kill 11", require_prompt_ready=False, low_latency=True,
        )

    def test_kill_retries_parser_failure_before_giving_up(self):
        lftp = TestLftp._build_test_lftp()
        status = LftpJobStatus(
            job_id=11,
            job_type=LftpJobStatus.Type.PGET,
            state=LftpJobStatus.State.RUNNING,
            name="rc",
            flags="-c",
            remote_path="/remote/rc",
            local_path="/local/incomplete/rc.lftp"
        )
        polls = iter([
            (None, False),
            ([status], True),
        ])

        def status_side_effect():
            statuses, healthy = next(polls)
            lftp._Lftp__last_status_poll_healthy = healthy
            return statuses

        lftp.status = MagicMock(side_effect=status_side_effect)

        with patch("lftp.lftp.time.sleep") as sleep:
            killed = lftp.kill("rc")

        self.assertTrue(killed)
        self.assertEqual(2, lftp.status.call_count)
        sleep.assert_called_once_with(0.05)
        lftp._Lftp__run_command.assert_called_once_with(
            "kill 11", require_prompt_ready=False, low_latency=True,
        )

    def test_kill_retries_transient_empty_between_multiple_matches(self):
        lftp = TestLftp._build_test_lftp()
        first_status = LftpJobStatus(
            job_id=11,
            job_type=LftpJobStatus.Type.PGET,
            state=LftpJobStatus.State.RUNNING,
            name="rc",
            flags="-c",
            remote_path="/remote/rc",
            local_path="/local/incomplete/rc.lftp"
        )
        second_status = LftpJobStatus(
            job_id=12,
            job_type=LftpJobStatus.Type.PGET,
            state=LftpJobStatus.State.RUNNING,
            name="rc",
            flags="-c",
            remote_path="/remote/rc",
            local_path="/local/incomplete/rc.lftp"
        )
        polls = iter([([first_status, second_status], True)])

        def status_side_effect():
            statuses, healthy = next(polls)
            lftp._Lftp__last_status_poll_healthy = healthy
            return statuses

        lftp.status = MagicMock(side_effect=status_side_effect)

        with patch("lftp.lftp.time.sleep") as sleep:
            killed = lftp.kill("rc")

        self.assertTrue(killed)
        self.assertEqual(1, lftp.status.call_count)
        self.assertEqual(
            [("kill 11",), ("kill 12",)],
            [call.args for call in lftp._Lftp__run_command.call_args_list]
        )
        sleep.assert_not_called()
