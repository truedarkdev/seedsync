"""Explicit writer barriers for the private capture reader fixtures."""

from contextlib import contextmanager
from pathlib import Path

from controller.private_status_writer import CaptureResult, process_capture


def wait_private_capture():
    assert process_capture().flush(timeout=5.0) is not CaptureResult.TIMED_OUT, "private capture writer did not drain"


def reset_private_capture():
    capture = process_capture()
    assert capture.close(timeout=5.0) is not CaptureResult.TIMED_OUT, "private capture writer did not retire"
    assert capture.begin()


@contextmanager
def private_capture_session():
    reset_private_capture()
    try:
        yield
    finally:
        reset_private_capture()


def private_capture_paths(directory: Path):
    wait_private_capture()
    return directory.glob("status-join-*.jsonl")


def private_capture_line_count(directory: Path) -> int:
    with next(private_capture_paths(directory)).open(encoding="utf-8") as file:
        return sum(1 for _ in file)
