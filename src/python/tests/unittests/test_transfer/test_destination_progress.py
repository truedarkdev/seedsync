import os
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import patch

from transfer.destination_progress import DestinationProgress, Measurement, measure


def test_reading_failures_and_out_of_order_samples_do_not_create_speed():
    progress = DestinationProgress()
    assert progress.counters(Measurement(80, 1)).speed is None
    assert progress.counters(Measurement(100, 2)).speed == 20
    assert progress.counters(Measurement(800, 1.5)).size_local is None
    assert progress.counters(Measurement(110, 3)).speed == 10
    assert progress.counters(Measurement(None, 4)).size_local is None
    assert progress.counters(Measurement(120, 5)).speed is None
    assert progress.counters(Measurement(0, 6)).speed is None
    assert progress.counters(Measurement(0, 7)).speed == 0


def test_folder_measurements_are_delivered_once_and_never_report_a_partial_walk(tmp_path):
    folder = str(tmp_path)
    (tmp_path / "part").write_bytes(b"data")
    (tmp_path / "nested").mkdir()
    (tmp_path / "nested" / "part").write_bytes(b"more")
    progress = DestinationProgress()
    with ThreadPoolExecutor(max_workers=1) as pool:
        assert progress.sample_async(pool, folder, True) is None
        progress.pending.result(timeout=2)
        assert progress.sample_async(pool, folder, True).size == 8

    read = os.scandir

    def fail_nested(path):
        if path != folder:
            raise PermissionError()
        return read(path)

    with patch("os.scandir", side_effect=fail_nested):
        assert measure(folder, True).size is None
    assert measure(folder, False).size is None


def test_sparse_length_does_not_count_as_transferred_bytes(tmp_path):
    item = tmp_path / "file"
    with item.open("wb") as stream:
        stream.truncate(1024 * 1024)
    with patch("os.stat", return_value=SimpleNamespace(
        st_mode=item.stat().st_mode, st_blocks=0, st_size=1024 * 1024,
    )):
        assert measure(str(item), False).size is None
