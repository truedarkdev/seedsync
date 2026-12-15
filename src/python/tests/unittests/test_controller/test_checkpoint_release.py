from datetime import datetime, timedelta

import pytest

from controller.checkpoint_release import CheckpointSources
from controller.model_builder import ModelBuilder
from controller.pending_completion import PendingCompletions
from controller.pending_completion_floor import CapturedCompletionFloor, PendingCompletionProgress
from controller.scan import ScannerResult
from lftp import LftpJobStatus
from model import Model, ModelFile
from system import SystemFile


def _sources(pair):
    model = Model()
    file = ModelFile("payload", False)
    file.path_pair_id = pair
    file.state = ModelFile.State.DOWNLOADING
    file.download_progress = 75
    model.add_file(file)
    scan_file = SystemFile(file.name, 9, False)
    scan_file.status_sidecar_ready = True
    scan = ScannerResult(datetime.now() + timedelta(seconds=1), [scan_file])
    return file, CheckpointSources(model, ModelBuilder(), scan, None, None, set())


def test_legacy_checkpoint_cannot_release_another_pairs_same_name_transfer():
    peer, sources = _sources("pair-b")
    assert sources.model.get_file(peer.name) is peer
    pending = PendingCompletions([(peer.name, None, None)])
    assert not sources.releases(pending, PendingCompletionProgress(), {peer.name: (1, "pget")}, {}, [])


@pytest.mark.parametrize("lane,job_id,allow", [
    ("raw", 7, True), ("raw", 8, False), ("display", 9, False), ("display", -1, True),
])
def test_checkpoint_release_requires_exact_job_and_preserves_stop(lane, job_id, allow):
    file, sources = _sources(None)
    pending = PendingCompletions([(file.name, None, None)])
    progress = PendingCompletionProgress()
    progress.register(file.file_id, CapturedCompletionFloor((9, 90), (7, "pget")))
    status = LftpJobStatus(job_id, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, file.name, "")
    raw = {file.file_id: [status]} if lane == "raw" else {}
    displayed = [status] if lane == "display" else []
    releases = sources.releases(pending, progress, {file.file_id: (8, "pget")}, raw, displayed)
    assert bool(releases) is allow
    assert file.download_progress == 75
    if allow:
        release = releases[file.file_id]
        assert release.identity == (7, "pget")
        file.explicitly_stopped = True
        release.clear_live_progress()
        assert file.explicitly_stopped and file.download_progress == 75
