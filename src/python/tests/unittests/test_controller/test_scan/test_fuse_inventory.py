"""Final library enumeration must distinguish unlinked FUSE files from real payloads."""

import os
from unittest.mock import patch

import pytest

from controller.scan import LocalScanner, ScannerError
from model import ModelFile
from system import SystemScanner
from tests.unittests.test_controller.test_scan.test_partial_coverage import _controller


def test_final_inventory_drops_only_unlinked_fuse_files(tmp_path, caplog):
    with _controller(tmp_path, tmp_path / "final") as (controller, scan):
        final = tmp_path / "final" / "one"
        remote = tmp_path / "one" / "remote"
        ghost = final / ".fuse_hidden0000000000000001"
        linked = ".fuse_hidden0000000000000002"
        for name in ("placed", linked):
            (final / name).write_bytes(b"payload")
            (remote / name).write_bytes(b"payload")
        ghost.write_bytes(b"payload")
        (final / ".metadata").write_bytes(b"ok")
        model = controller._Controller__model

        def verify(count):
            assert controller.scans.reconciled("one")
            summary, = (row for row in controller.get_model_summary()["path_pairs"] if row["path_pair_id"] == "one")
            assert summary["local_library_state"] == "up_to_date"
            assert summary["root_count"] == summary["local_library_file_count"] == count
            assert summary["local_library_size"] == (count - 1) * 7 + 2
            assert model.published_file(ModelFile.build_file_id(linked, "one")).state == ModelFile.State.DOWNLOADED
            assert not controller._Controller__lftp.queue.called

        # A previously linked name can be present in the last published snapshot.
        scan()
        verify(4)
        real_lstat = os.lstat
        observed = []

        def observe(path, *args, **kwargs):
            info = real_lstat(path, *args, **kwargs)
            if path == str(ghost):
                observed.append(path)
                fields = list(info)
                fields[3] = 0  # FUSE still exposes the open file after unlink.
                return os.stat_result(fields)
            return info

        with patch("os.lstat", observe):
            scan()
            verify(3)
            assert observed
            assert model.published_file(ModelFile.build_file_id(ghost.name, "one")) is None
            assert ghost.name in SystemScanner(str(final)).root_names()
            assert ghost.name not in {f.name for f in LocalScanner(str(final), False).scan()}
            (remote / ghost.name).write_bytes(b"payload")
            scan()
            counterpart = model.published_file(ModelFile.build_file_id(ghost.name, "one"))
            assert counterpart.remote_present and not counterpart.local_present
            assert not controller._Controller__lftp.queue.called
            (remote / ghost.name).unlink()
        ghost.unlink()
        scan()
        verify(3)
        assert not [row for row in caplog.records if row.name == "SystemScanner" and row.levelno >= 30]


def test_unreadable_fuse_candidate_is_unknown_without_warning(tmp_path, caplog):
    with _controller(tmp_path, tmp_path / "final") as (controller, scan):
        payload = tmp_path / "final" / "one" / ".fuse_hidden0000000000000001"
        payload.write_bytes(b"real")
        real_lstat = os.lstat

        def denied(path, *args, **kwargs):
            if path == str(payload):
                raise PermissionError(13, "access denied", path)
            return real_lstat(path, *args, **kwargs)

        with patch("os.lstat", denied):
            scan()
            assert not controller.scans.reconciled("one")
            assert controller.scans.observation("local", "one", payload.name) is None
            assert not [row for row in caplog.records if row.name == "SystemScanner" and row.levelno >= 30]
        scan()
        assert controller.scans.reconciled("one")
        key = ModelFile.build_file_id(payload.name, "one")
        assert controller._Controller__model.published_file(key).local_present


def test_linked_fuse_name_lost_after_manifest_still_requires_retry(tmp_path):
    payload = tmp_path / ".fuse_hidden0000000000000001"
    payload.write_bytes(b"real")
    reader = LocalScanner(str(tmp_path), False)
    manifests = []

    def remove_after_manifest(files, pair, pair_name, names, complete):
        manifests.append(names)
        assert names == {payload.name}
        payload.unlink()

    reader.set_progress_callback(remove_after_manifest)
    with pytest.raises(ScannerError) as failure:
        reader.scan()
    assert failure.value.recoverable and manifests == [{payload.name}]
