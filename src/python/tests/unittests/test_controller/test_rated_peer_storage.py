"""Join rated native job titles to the same physical peer across two polls."""

from dataclasses import replace
from datetime import datetime
import shutil
import sys
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from controller.lftp_status_intake import LftpStatusObservation
from controller.retirement_history import RetirementHistory
from controller.scan.local_scanner import LocalScanner
from controller.scan.multi_path_scanner import MultiPathLocalScanner
from lftp.job_status_parser import LftpJobStatusParser
from model import ModelFile
from tests.unittests.test_controller.test_independent_download_updates import _downloads
from tests.unittests.test_lftp import test_lftp


pytestmark = pytest.mark.skipif(not sys.platform.startswith("linux"), reason="requires Linux mount identity")


def _poll(owner, root, pair, speed, *, name="other.bin", directory=None, summary_speed=None):
    backend = test_lftp.TestLftp._build_status_poll_test_lftp()
    backend._Lftp__job_status_parser = LftpJobStatusParser()
    backend._Lftp__path_pairs_by_id = {
        key: dict(name=key, remote_path=str(root / key / "remote"), local_path=str(root / key / "stage"))
        for key in ("one", "two")
    }
    source = str(root / pair / "remote" / name)
    destination = str(directory or root / pair / "stage") + "/"
    quoted = f'"{source}"' if " " in source else source
    title = f"[3] pget -c {quoted} -o {destination}"
    frame = (
        f"[0] queue (sftp://user@host)  -- {speed} MiB/s\n"
        "\tsftp://user@host/remote\n"
        f"\tNow executing: {title} -- {summary_speed or speed} MiB/s\n"
        f" {title}  -- {speed} MiB/s\n"
        "\tsftp://user@host/remote\n"
        f"\t`{source}', got 20 of 100 (20%) 1.0M/s eta:2s\n"
    )
    backend._Lftp__run_command = Mock(return_value=frame)
    result = backend.poll_transfers()
    assert result.healthy and len(result.statuses) == 1
    state = owner._lftp_status
    epoch = owner._Controller__progress_publication_epoch
    state.accept_native(result, epoch, "poll")
    state.consume(LftpStatusObservation("healthy", result.statuses, True, datetime.now()),
                  epoch, current_epoch=epoch)
    return replace(owner._completion_custody(), backend=backend), result


def _split(owner, root):
    key = ModelFile.build_file_id("peer", "one")
    file = owner._Controller__model.get_file(key)
    base = root / "one"
    remote = base / "remote" / "peer"
    (base / "stage" / "peer").mkdir()
    shutil.copy2(remote / "payload.bin", base / "stage" / "peer" / "payload.bin")
    (remote / "done.bin").write_bytes(b"done")
    (base / "final" / "peer").mkdir()
    shutil.copy2(remote / "done.bin", base / "final" / "peer" / "done.bin")
    local, = MultiPathLocalScanner([LocalScanner(
        str(base / "final"), False, staging_path=str(base / "stage"), path_pair_id="one",
    )]).scan()
    source, = MultiPathLocalScanner([LocalScanner(
        str(base / "remote"), False, path_pair_id="one",
    )]).scan()
    assert {leaf.is_staging for leaf in local.iter_children()} == {True, False}
    return file, source, local


@pytest.mark.parametrize("pair,name", [("one", "other.bin"), ("two", "other  -- file.bin")])
@pytest.mark.parametrize("change", ["speed", "lifecycle", "destination"])
def test_rated_peer_storage_receipt_tracks_the_actual_job_and_folder(tmp_path, pair, name, change):
    with _downloads(tmp_path) as owner:
        file, remote, local = _split(owner, tmp_path)
        custody, first = _poll(owner, tmp_path, pair, "24.06", name=name)
        assert first.complete and custody.root_ownership_clear(file)
        check = custody.folder_storage_check(file, remote, local, final=False)
        assert check is not None and check.read()
        assert custody.regular_scope_disjoint("one")
        assert first.statuses[0].local_path == str(tmp_path / pair / "stage") + "/"
        assert first.statuses[0].name == name
        wake = Event()
        history = RetirementHistory(wake.set)
        rows = SimpleNamespace(epoch=owner._Controller__progress_publication_epoch)
        candidate = SimpleNamespace(folders=SimpleNamespace(controller=owner),
                                    transfer=SimpleNamespace(rows=rows), model_builder=owner._Controller__model_builder)
        try:
            assert not history.folder_ready(candidate, file, check, remote, local)
            assert wake.wait(2)
            if change == "lifecycle":
                owner.transfer_lifecycle.advance(file.file_id)
            wrong = tmp_path / pair / "stage" / "wrong" if change == "destination" else None
            custody, second = _poll(owner, tmp_path, pair, "11.99", name=name, directory=wrong)
            assert second.complete and custody.root_ownership_clear(file)
            next_check = custody.folder_storage_check(file, remote, local, final=False)
            assert next_check is not None
            assert next_check.read() is (change != "destination")
            assert history.folder_ready(candidate, file, next_check, remote, local) is (change == "speed")
        finally:
            history.close()


@pytest.mark.parametrize("change", ["mismatched_rate", "other_pair", "overlap"])
def test_rated_peer_cannot_supply_missing_ownership(tmp_path, change):
    with _downloads(tmp_path) as owner:
        file, _, _ = _split(owner, tmp_path)
        custody, poll = _poll(
            owner, tmp_path, "one", "24.06",
            summary_speed="7.5" if change == "mismatched_rate" else None,
            directory=tmp_path / "two" / "stage" if change == "other_pair" else None,
            name="peer" if change == "overlap" else "other.bin",
        )
        if change == "mismatched_rate":
            assert not poll.complete
        if change == "other_pair":
            assert not custody.regular_scope_disjoint("one")
        assert not custody.root_ownership_clear(file)
