"""Run real local writers through rclone's launch, poll, stop and reap boundaries."""

import sys
import time
from pathlib import Path
from unittest.mock import patch

import pytest

from transfer.rclone_backend import RcloneTransferBackend, RcloneTransferError


@pytest.fixture
def backend(tmp_path):
    with patch.object(RcloneTransferBackend, "_RcloneTransferBackend__resolve_rclone_executable",
                      return_value=sys.executable):
        adapter = RcloneTransferBackend("example.test", 22, "user", None, use_ssh_key=True)
    adapter.set_base_local_dir_path(str(tmp_path))
    adapter.num_parallel_jobs = 1
    try:
        yield adapter
    finally:
        adapter.exit()


def _terminal_events(adapter):
    seen = []
    deadline = time.monotonic() + 4
    while time.monotonic() < deadline:
        poll = adapter.poll_transfers()
        seen.extend((event.identity, event.outcome) for event in poll.exits)
        if not poll.statuses:
            assert not adapter.poll_transfers().exits
            return seen
        time.sleep(0.01)
    pytest.fail("the writer or its queued peer did not exit")


@pytest.mark.parametrize("fail", [False, True])
def test_large_child_output_never_fills_the_last_slot(backend, fail):
    config = backend._RcloneTransferBackend__config_path
    noisy = (
        "import sys; sys.stderr.buffer.write(b'x' * 2097152); sys.stderr.flush(); "
        "sys.stdout.buffer.write(b'y' * 2097152); sys.stdout.flush(); "
        "sys.stderr.buffer.write(b'\\ninvalid \\xff bytes\\n'); "
        "print('cannot open ' + sys.argv[1], file=sys.stderr); sys.exit(int(sys.argv[2]))"
    )

    def command(job):
        return [sys.executable, "-c", noisy, config, str(int(fail))] if job.name == "noisy" else [
            sys.executable, "-c", "pass",
        ]

    with patch.object(backend, "_RcloneTransferBackend__build_command", command):
        first = backend.queue("noisy", False)
        second = backend.queue("quiet", False)
        assert _terminal_events(backend) == [(first, "failed" if fail else "succeeded"), (second, "succeeded")]
    if fail:
        with pytest.raises(RcloneTransferError, match="cannot open <rclone-config>") as error:
            backend.raise_pending_error()
        assert str(Path(config).parent) not in str(error.value)
        assert len(str(error.value)) < 10000
    backend.raise_pending_error()


def test_cancel_a_noisy_writer_releases_the_queued_peer(backend, tmp_path):
    started = tmp_path / "started"
    script = (
        "import pathlib, sys\n"
        "sys.stderr.buffer.write(b'x' * 2097152)\n"
        "pathlib.Path(sys.argv[1]).touch()\n"
        "while True: sys.stdout.buffer.write(b'y' * 65536)\n"
    )
    with patch.object(backend, "_RcloneTransferBackend__build_command",
                      lambda j: [sys.executable, "-c", script if j.name == "noisy" else "pass", str(started)]):
        first = backend.queue("noisy", False)
        second = backend.queue("quiet", False)
        deadline = time.monotonic() + 3
        while not started.exists() and time.monotonic() < deadline:
            time.sleep(.01)
        assert started.exists()
        assert backend.kill("noisy")
        assert _terminal_events(backend) == [(first, "cancelled"), (second, "succeeded")]
        backend.raise_pending_error()


def test_reader_start_failure_does_not_leave_an_unowned_writer(backend):
    with patch.object(backend, "_RcloneTransferBackend__build_command",
                      lambda _: [sys.executable, "-c", "import time; time.sleep(20)"]), \
            patch("transfer.rclone_output.Thread.start", side_effect=RuntimeError("busy")):
        with pytest.raises(RcloneTransferError, match="could not start"):
            backend.queue("unavailable", False)
    poll = backend.poll_transfers()
    assert not poll.statuses and not poll.exits
