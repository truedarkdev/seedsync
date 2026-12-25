"""Real Queue through staging, private copy and Final with an unrecoverable prior workspace."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
import tempfile
from unittest.mock import patch
from urllib.parse import urlencode

import pytest

from controller.private_move_copy import PrivateMoveCopy
from model import ModelFile
from tests.integration.test_controller import test_controller_multi_path as fixtures
from tests.unittests.test_controller.test_move_copy_ownership import _substitute_workspace
from tests.utils import requires_live_ssh


@requires_live_ssh
@pytest.mark.skipif(not PrivateMoveCopy.supported() or not Path("/dev/shm").is_dir(),
                    reason="requires Linux descriptor leases and distinct filesystems")
@pytest.mark.parametrize("legacy", [False, True])
@pytest.mark.timeout(35)
def test_queue_reaches_cross_device_final_after_workspace_identity_change(legacy):
    fixture = fixtures.TestControllerMultiPath()
    with ExitStack() as cleanup:
        stage = cleanup.enter_context(tempfile.TemporaryDirectory(dir="/dev/shm"))
        fixture.setUp()
        cleanup.callback(fixture.doCleanups)
        cleanup.callback(fixture.tearDown)
        fixture.context.config.lftp.staging_path = stage
        fixture.context.config.to_file(str(Path(fixture.work_dir, "settings.cfg")))
        pair, name = fixture.movies_pair_id, "separate.bin"
        key = ModelFile.build_file_id(name, pair)
        final = Path(fixture.local_movies, name)
        assert Path(stage).stat().st_dev != final.parent.stat().st_dev
        existing = final.parent / "existing"
        existing.mkdir()
        (existing / "kept.bin").write_bytes(b"old private bytes")
        ticket, scratch, original = _substitute_workspace(
            Path(fixture.work_dir), existing, None if legacy else [pair],
        )
        preserved = {path: path.read_bytes() for path in (
            ticket, scratch / "payload", scratch / "lease", original / "payload",
            original / "lease", existing / "kept.bin",
        )}
        payload = b"new verified transfer" * 8192
        Path(fixture.remote_movies, name).write_bytes(payload)
        fixture._allow_group_access(fixture.remote_movies)
        fixture._start_controller()
        owner = fixture.controller
        app = fixture._authenticated_delete_app()
        fixture._process_until(lambda: owner.scans.reconciled(pair), "initial scan unavailable")
        stage_file = Path(owner._placement_paths.stage(pair), name)
        query = urlencode({"file_id": key, "path_pair_id": pair})
        writes = []
        write_ticket = PrivateMoveCopy._write_ticket

        def observe(lane, record):
            write_ticket(lane, record)
            writes.append(lane._record)

        with patch.object(PrivateMoveCopy, "_write_ticket", observe), ThreadPoolExecutor(1) as pool:
            request = pool.submit(app.post, f"/server/command/queue/{name}?{query}", expect_errors=True)
            fixture._process_until(request.done, "Queue did not return")
            assert request.result().status_int == 200
            fixture._process_until(
                lambda: final.is_file() and not stage_file.exists()
                and owner._Controller__model.published_file(key).state == ModelFile.State.DOWNLOADED,
                "disjoint transfer did not settle",
            )
            assert len(writes) == 1 and writes[0] != ticket
            fixture._process_until(lambda: not writes[0].exists(), "peer scratch was not retired")
        assert final.read_bytes() == payload
        assert {path: path.read_bytes() for path in preserved} == preserved
