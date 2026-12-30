"""A queued sibling can change its timestamp while another regular file advances."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timedelta
from threading import Event
from unittest.mock import Mock, patch
import shutil
import sys

import pytest

from common.performance_diagnostics import (
    MODEL_BUILDER_INVALIDATION_DOWNLOADED_FILES as FILES,
    MODEL_BUILDER_INVALIDATION_DOWNLOADED_TIMESTAMPS as TIMES,
    MODEL_BUILDER_INVALIDATION_EXPLICIT as EXPLICIT,
    MODEL_BUILDER_INVALIDATION_LFTP_STATUSES as STATUSES,
)
from controller import Controller, ModelBuilder
from controller.render_invalidations import RenderInvalidations
from lftp import LftpJobStatus
from lftp.job_status_parser import LftpJobStatusParser
from model import ModelFile, VersionOnlyModelListener
from tests.unittests.test_controller.test_default_mirror_handoff import _default_mirror_controller
from tests.unittests.test_controller.test_deferred_regular_handoff import _record, _running
from tests.unittests.test_controller.test_independent_download_updates import _drive, _submit
from tests.unittests.test_lftp import test_lftp


@pytest.mark.parametrize("event", ["other", "cross", "same", "unknown", "mixed", "marker", "only_active"])
def test_scoped_timestamp_invalidation_keeps_authoritative_work_pending(event):
    key = ModelFile.build_file_id("first", "one")
    peer = ModelFile.build_file_id("first", "two") if event == "cross" else ModelFile.build_file_id("next", "one")
    changes = RenderInvalidations()
    changes.add(STATUSES, touched_lftp_root_file_ids={key})
    if event != "only_active":
        changes.add(EXPLICIT)
    changes.add(TIMES, affected_file_ids={peer})
    if event in ("same", "unknown", "mixed"):
        changes.add(TIMES, affected_file_ids={"same": {key}, "unknown": None, "mixed": {key, peer}}[event])
    if event == "marker":
        changes.add(FILES, affected_file_ids={key})
    before = changes.tokens.copy()
    assert changes.regular_rebuild(key) is (event in ("other", "cross"))
    assert changes.tokens == before


@pytest.mark.skipif(sys.platform != "linux", reason="requires native scanner runtime")
@pytest.mark.parametrize("event", ["advance", "same", "unknown", "epoch", "session", "expired", "replacement", "restart"])
def test_disjoint_timestamp_does_not_hold_a_measured_peer_after_queue(tmp_path, event):
    with _default_mirror_controller(tmp_path) as (owner, remote, stage, final, active, local, sources, poll, _):
        owner._Controller__context.performance_diagnostics = None
        runtime, state = owner._Controller__lftp_owner, owner._lftp_status
        builder, model = owner._Controller__model_builder, owner._Controller__model
        mirror = LftpJobStatus(1, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "folder", "")
        mirror.path_pair_id = "one"
        mirror.total_transfer_state = LftpJobStatus.TransferState(95, 100, 95, 20, 1)
        mirror.add_active_file_transfer_state("leaf", mirror.total_transfer_state)
        peer, queued = _running(2, 1), _running(3, 0)
        peer.remote_path, peer.local_path = str(remote / peer.name), str(stage) + "/"
        (remote / mirror.name).mkdir()
        (remote / mirror.name / "leaf").write_bytes(b"x" * 100)
        for job in peer, queued:
            (remote / job.name).write_bytes(b"y" * 100)
        for scanner in active, local, sources:
            scanner._ScannerProcess__run_inline_scan()
        poll([])
        poll([mirror])
        shutil.copytree(remote / mirror.name, stage / mirror.name)
        poll([peer])
        assert owner._pending_completions.folders.mirror(mirror.file_id) is not None
        assert not model.published_file(peer.file_id).is_stoppable
        (stage / (peer.name + ".lftp")).write_bytes(b"y" * 100)
        (stage / (peer.name + ".lftp.lftp-pget-status")).write_text("size=100\n0.pos=2\n")
        active._ScannerProcess__run_inline_scan()

        engine = owner._Controller__lftp = test_lftp.TestLftp._build_status_poll_test_lftp()
        engine._Lftp__job_status_parser = LftpJobStatusParser()
        engine._Lftp__path_pairs_by_id = {"one": dict(name="one", remote_path=str(remote), local_path=str(stage))}
        command = engine._Lftp__run_command = Mock()
        build = ModelBuilder.build_model
        ready = Event()

        def read(*args, **kwargs):
            assert ready.wait(3)
            jobs = [(peer, 5)] if command.call_count == 1 else [(peer, 17), (queued, 0)]
            headers = [f"[{j.id}] pget -c {remote / j.name} -o {stage}/" for j, _ in jobs]
            if event == "replacement" and command.call_count == 2:
                headers[0] = headers[0].replace("[2]", "[7]")
            prefix = "[0] queue (sftp://user@host)  -- 20.00 MiB/s\n\tsftp://user@host/remote\n\tNow executing: "
            return prefix + "\n\t-".join(h + " -- 20.00 MiB/s" for h in headers) + "\n" + "".join(
                f" {h}  -- 20.00 MiB/s\n\tsftp://user@host/remote\n"
                f"\t`{remote / j.name}', got {n} of 100 ({n}%) 1.0M/s eta:2s\n"
                for h, (j, n) in zip(headers, jobs)
            )

        def complete_read(private, **kwargs):
            ready.set()
            result = runtime.status_future.result(timeout=2)
            assert result.healthy and result.complete and result.positive
            return build(private, **kwargs)

        command.side_effect = read
        builder.request_rebuild()
        state.refresh_at()
        with patch.object(ModelBuilder, "build_model", complete_read):
            owner.process()
        previous = runtime.status_future
        assert previous.result().statuses[0].total_transfer_state.size_local == 5
        assert model.published_file(peer.file_id).is_stoppable
        assert _record(owner, peer.file_id)["transferred_size"] == 1
        epoch = owner._Controller__progress_publication_epoch
        with patch.object(engine, "queue", return_value=True) as launch:
            reply = _submit(owner, Controller.Command.Action.QUEUE, queued.file_id)
            with patch.object(owner, "_get_lftp_status_snapshot", return_value=None):
                _drive(owner, lambda: reply)
            assert reply == ["ok"]
            launch.assert_called_once()
        assert owner._Controller__progress_publication_epoch == epoch + 1
        assert runtime.status_future is None and state.adopted is None
        local._ScannerProcess__run_inline_scan()
        ready.clear()
        builder.request_rebuild()
        state.refresh_at()
        with patch.object(ModelBuilder, "build_model", complete_read):
            owner.process()
        current = runtime.status_future
        assert current is not None and current is not previous and command.call_count == 2
        fresh = current.result()
        assert [(r.file_id, r.total_transfer_state.size_local) for r in fresh.statuses] == [
            (peer.file_id, 17), (queued.file_id, 0),
        ]
        assert state.adopted is None and _record(owner, peer.file_id)["transferred_size"] == 1
        witnesses = owner._Controller__updater._checkpoint_ownership._committed
        prior = witnesses[peer.file_id]
        if event == "same":
            builder.set_downloaded_timestamps({peer.file_id: 1_700_000_000})
        elif event == "unknown":
            witnesses.pop(peer.file_id)
        elif event == "epoch":
            witnesses[peer.file_id] = replace(prior, publication_epoch=epoch)
        elif event == "session":
            witnesses[peer.file_id] = replace(prior, session="superseded")
        elif event == "expired":
            witnesses[peer.file_id] = replace(prior, expiry=datetime.min)
        elif event == "restart":
            owner.transfer_lifecycle.epochs[peer.file_id] = prior.lifecycle_epoch + 1
        entered, release = Event(), Event()
        revisions = []
        counts = []

        class Reader(VersionOnlyModelListener):
            def model_version_published(self, scope, version, pair, file_id):
                snapshot = model.downloads
                counts.append(snapshot.lookup("one", peer.file_id).record()["transferred_size"])
                revisions.append(tuple(snapshot.lookup("one", j.file_id).summary.project().visible_state
                                       for j in (mirror, peer, queued)))

        model.add_listener(Reader())

        def hold(private, **kwargs):
            entered.set()
            assert release.wait(3)
            return build(private, **kwargs)

        with patch.object(ModelBuilder, "build_model", hold), ThreadPoolExecutor(1) as pool, \
                patch("controller.lftp_status_intake.accepted_status_poll_deadline",
                      return_value=datetime.now() + timedelta(seconds=5)):
            turn = pool.submit(owner.process)
            try:
                assert entered.wait(2)
                assert not turn.done() and state.adopted.statuses is fresh.statuses
                assert runtime.status_future is None and command.call_count == 2
                tokens = builder._ModelBuilder__invalidations.tokens
                affected = [keys for reason, keys in tokens.values() if reason == TIMES]
                expected = {queued.file_id, peer.file_id} if event == "same" else {queued.file_id}
                assert set().union(*affected) == expected
                assert _record(owner, peer.file_id)["transferred_size"] == (17 if event == "advance" else 1)
                assert model.get_file(peer.file_id).transferred_size == 1
                assert revisions == ([("downloading", "downloading", "queued")] if event == "advance" else [])
            finally:
                release.set()
                turn.result(timeout=3)
        assert _record(owner, peer.file_id)["transferred_size"] == 17
        assert _record(owner, mirror.file_id)["view"]["status"] == "moving"
        assert not (final / mirror.name).exists()
        assert revisions[-1] == ("moving", "downloading", "downloading")
        assert counts == sorted(counts) and counts[-1] == 17
        assert not any(reason == TIMES for reason, _ in builder._ModelBuilder__invalidations.tokens.values())
        assert runtime.status_future is None and command.call_count == 2
