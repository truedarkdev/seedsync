"""Adopt a completed folder read even while an obsolete model is still being built."""

from contextlib import contextmanager
from datetime import datetime
import json
from threading import Event
from time import monotonic
from unittest.mock import Mock, patch

import pytest

from common import PerformanceDiagnosticsCollector
from controller import Controller
from controller.peer_observation import PeerObservations
from lftp.job_status_parser import LftpJobStatusParser
from model import ModelFile
from tests.unittests.test_lftp import test_lftp
from tests.unittests.test_controller.test_independent_download_updates import _downloads, _drive, _submit
from tests.unittests.test_controller.test_render_progress import _blocked, _Subscriber, _stream


@contextmanager
def _running_folder(tmp_path, pair):
    with _downloads(tmp_path) as controller:
        key = ModelFile.build_file_id("peer", "one")
        second = tmp_path / pair / "remote" / "next.bin"
        second.write_bytes(b"x" * 100)
        (second.parent / "last.bin").write_bytes(b"x" * 100)
        controller._Controller__remote_scan_process.run_loop()
        model = controller._Controller__model
        other = ModelFile.build_file_id("next.bin", pair)
        _drive(controller, lambda: model.has_root_file(other))
        reply = _submit(controller, Controller.Command.Action.QUEUE, key)
        _drive(controller, lambda: reply)
        assert reply == ["ok"]
        engine = test_lftp.TestLftp._build_status_poll_test_lftp()
        controller._Controller__lftp = engine
        engine._Lftp__job_status_parser = LftpJobStatusParser()
        engine._Lftp__path_pairs_by_id = {
            k: dict(name=k, remote_path=str(tmp_path / k / "remote"), local_path=str(tmp_path / k / "stage"))
            for k in ("one", "two")
        }

        def frame(size):
            job = f"[5] mirror -c {tmp_path / 'one' / 'remote' / 'peer'} {tmp_path / 'one' / 'stage'}/"
            return (
                "[0] queue (sftp://user@host)  -- 22.00 MiB/s\n"
                "\tsftp://user@host/remote\n"
                f"\tNow executing: {job} -- {size}/100 ({size}%)\n"
                f" {job}  -- {size}/100 ({size}%)\n"
                f"\\transfer `payload.bin'\n`payload.bin', got {size} of 100 ({size}%)\n"
            )

        owner = controller._Controller__lftp_owner
        state = owner.status
        command = engine._Lftp__run_command = Mock()
        consume = state.consume

        def settle(*args, **kwargs):
            result = consume(*args, **kwargs)
            if result.fresh_healthy:
                state.refresh_at(state.expires_at)
            return result

        with patch.object(state, "consume", settle):
            for i, size in enumerate((10, 27), 1):
                command.return_value = frame(size)
                state.refresh_at()
                assert controller._get_lftp_status_snapshot() is None
                poll = owner.status_future
                response = poll.result(timeout=2)
                assert response.healthy and response.complete and response.positive
                assert len(response.statuses) == 1 and response.statuses[0].file_id == key
                controller.runtime_turn.run()
                assert command.call_count == i and state.adopted.statuses is response.statuses
                assert model.published_file(key).transferred_size == size
        assert model.published_file(key).is_stoppable
        assert model.published_file_with_job_identity(key)[1] == (5, "mirror")
        yield controller, key, second, other, engine, command, frame, settle


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("after", [False, True], ids=["before", "after"])
@pytest.mark.parametrize("change", [
    "advance", "disabled", "broken", "ordinary", "stale", "reset", "job", "session", "expired",
    "stopped", "moved", "ingress", "shutdown", "unhealthy", "lost", "source", "terminal",
])
def test_folder_intake_during_rebuild(tmp_path, pair, after, change):
    with _running_folder(tmp_path, pair) as (controller, key, second, other, engine, command, frame, _):
        model = controller._Controller__model
        owner = controller._Controller__lftp_owner
        state = owner.status
        if after:
            with patch.object(engine, "queue", return_value=True) as launch:
                answer = _submit(controller, Controller.Command.Action.QUEUE, other)
                with patch.object(controller, "_get_lftp_status_snapshot", return_value=None):
                    _drive(controller, lambda: answer)
                assert answer == ["ok"]
                launch.assert_called_once()
            assert state.adopted is None and state.latest is None
        metrics = PerformanceDiagnosticsCollector(lambda: change != "disabled")
        controller._Controller__context.performance_diagnostics = metrics
        generation = metrics.duration_generation()
        controller.peer_observations = observed = PeerObservations()
        if change == "broken":
            observed.append_admission = Mock(side_effect=RuntimeError("observation failed"))
        owner.request_observer = observed.request
        sent = Event()
        listener = _Subscriber(model, key)
        model.add_listener(listener)
        entered, release = Event(), Event()

        def delayed(*args, **kwargs):
            entered.set()
            assert release.wait(5)
            assert command.call_count == 3
            if change == "unhealthy":
                raise RuntimeError("no response")
            current = frame({"reset": 0, "stale": 27, "terminal": 100}.get(change, 42))
            if change == "job":
                current = current.replace("[5]", "[9]")
            if change == "source":
                current = current.replace("/remote/peer", "/remote/different")
            if after:
                lines = current.splitlines(keepends=True)
                lines.insert(3, f"\tCommands queued:\n\t1. pget -c {second} -o {tmp_path / pair / 'stage'}/\n")
                current = "".join(lines)
            return current

        command.side_effect = delayed
        stream = _stream(controller, "one")
        positive = change in ("advance", "disabled", "broken", "ordinary")
        try:
            with patch.object(engine, "queue", side_effect=lambda *a, **kw: sent.set() or True) as queued, \
                    _blocked(controller) as turn:
                assert entered.wait(1)
                poll = owner.status_future
                assert poll is not None and not poll.done()
                if change == "session":
                    controller._Controller__active_scan_process._ScannerProcess__session_token = "new"
                elif change == "expired":
                    state.expires_at = datetime.min
                elif change == "stopped":
                    controller._Controller__persist.stopped_file_names.add(key)
                elif change == "moved":
                    controller._pending_completions.add(("peer", "one", None))
                elif change == "ingress":
                    if after:
                        controller._Controller__pending_queues.next_sequence(other)
                    else:
                        controller.transfer_lifecycle.epochs[key] += 1
                elif change == "lost":
                    owner.discard_status()
                elif change == "shutdown":
                    owner.begin_closing()
                release.set()
                if change == "unhealthy":
                    with pytest.raises(RuntimeError, match="no response"):
                        poll.result(timeout=2)
                else:
                    response = poll.result(timeout=2)
                    if positive:
                        assert response.complete and response.healthy and response.positive
                        assert any(z.file_id == key and z.total_transfer_state.size_local == 42
                                   for z in response.statuses)
                if not positive:
                    assert not listener.ready.wait(.15)
                    assert model.published_file(key).transferred_size == 27 and not turn.done()
                    assert command.call_count == 3
                    if change in ("stale", "job", "moved", "terminal"):
                        attempts = observed.snapshot(generation)["render_admissions"]
                        skipped, = [e for e in attempts if e["reason"] == "folder_deferred"]
                        reason = {"stale": "unchanged", "job": "counter", "moved": "identity", "terminal": "counter"}
                        assert skipped["evidence"]["blocked_by"] == reason[change]
                    return
                assert listener.ready.wait(.8), observed.snapshot(generation)["render_admissions"]
                assert model.published_file(key).transferred_size == 42
                assert owner.status_future is None and state.adopted.statuses is response.statuses
                row, = controller.get_model_root_updates("one", [key])["records"]
                assert row["transferred_size"] == 42 and row["state"] == "downloading"
                update = json.loads(next(stream).split("data: ", 1)[1])
                assert any(r["file_id"] == key and r["transferred_size"] == 42 for r in update["records"])
                if change == "advance":
                    records = observed.snapshot(generation)
                    assert sum(r["reason"] == "folder_poll_ready" for r in records["render_admissions"]) == 1
                    taken = [(e["phase"], e["submitted_ns"]) for e in records["native_requests"]]
                    assert [phase for phase, _ in taken] == ["submitted", "taken"]
                    assert taken[0][1] == taken[1][1]
                if not after and change != "ordinary":
                    reply = _submit(controller, Controller.Command.Action.QUEUE, other)
                    assert sent.wait(1)
                    queued.assert_called_once()
                assert not turn.done() and command.call_count == 3
                state.refresh_at(state.expires_at)
        finally:
            release.set()
            stream.close()
        if after or change == "ordinary":
            assert model.published_file(key).transferred_size == 42
            assert not state.retry_active
            children = controller.get_model_page("one", 10, parent_file_id=key)["records"]
            assert [(r["name"], r["transferred_size"]) for r in children] == [("payload.bin", 42)]
            values = [size for _, size in listener.records]
            assert values and all(size == 42 for size in values)
        else:
            with patch.object(controller, "_get_lftp_status_snapshot", return_value=None):
                _drive(controller, lambda: reply)
            assert reply == ["ok"]
        assert command.call_count == 3


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("peer", ["waiting", "running"])
@pytest.mark.parametrize("change", ["current", "revoked", "replaced", "overlap", "stop"])
def test_folder_survives_consecutive_queue_requests(tmp_path, pair, peer, change):
    from controller import render_progress
    with _running_folder(tmp_path, pair) as (controller, key, second, other, engine, command, frame, settle):
        owner = controller._Controller__lftp_owner
        state = owner.status
        model = controller._Controller__model
        last = ModelFile.build_file_id("last.bin", pair)
        stage = tmp_path / pair / "stage"
        last_path = second.parent / "last.bin"

        def add(target):
            with patch.object(engine, "queue", return_value=True) as launch:
                answer = _submit(controller, Controller.Command.Action.QUEUE, target)
                with patch.object(controller, "_get_lftp_status_snapshot", return_value=None):
                    _drive(controller, lambda: answer)
                assert answer == ["ok"]
                launch.assert_called_once()

        def jobs(size, additional):
            payload = frame(size).splitlines(keepends=True)
            waiting = [] if peer == "running" else [second]
            if additional:
                waiting.append(last_path)
            if waiting:
                payload.insert(3, "\tCommands queued:\n" + "".join(
                    f"\t{i}. pget -c {path} -o {stage}/\n" for i, path in enumerate(waiting, 1)))
            if peer == "running":
                name = f"[6] pget -c {second} -o {stage}/"
                payload.insert(3, f"\t-{name} -- 20.00 MiB/s\n")
                payload.append(f" {name}  -- 20.00 MiB/s\n\tsftp://user@host/remote\n"
                               f"\t`{second}', got 20 of 100 (20%) 1.0M/s eta:2s\n")
            return "".join(payload)

        def amount():
            return model.published_file(key).transferred_size

        add(other)
        command.return_value = jobs(33, False)
        state.refresh_at()
        assert controller._get_lftp_status_snapshot() is None
        first = owner.status_future.result(timeout=2)
        assert first.healthy and first.complete and len(first.statuses) == 2
        with patch.object(state, "consume", settle):
            controller.runtime_turn.run()
        assert state.adopted.statuses is first.statuses and command.call_count == 3 and amount() == 33
        add(last)
        assert state.adopted is None and amount() == 33
        entered, release = Event(), Event()

        def delayed(*args, **kwargs):
            entered.set()
            assert release.wait(5)
            result = jobs(51, True)
            if change == "replaced":
                if peer == "running":
                    return result.replace("[6]", "[7]")
                return result.replace("/next.bin", "/unrecognized.bin")
            return result

        paths = render_progress.queue_transfer_paths

        def route(file, roots):
            found = paths(file, roots)
            if change == "overlap" and file.file_id == last:
                return found[:2] + (paths(model.get_file(key), roots)[1],)
            return found

        command.side_effect = delayed
        listener = _Subscriber(model, key)
        model.add_listener(listener)
        try:
            with patch.object(render_progress, "queue_transfer_paths", route), _blocked(controller) as turn:
                assert entered.wait(1)
                poll = owner.status_future
                if change == "stop":
                    controller._Controller__persist.stopped_file_names.add(other)
                elif change == "revoked":
                    controller._Controller__pending_queues.next_sequence(last)
                release.set()
                result = poll.result(timeout=2)
                assert result.healthy and result.complete and result.positive and len(result.statuses) == 3
                if change == "replaced" and peer == "waiting":
                    assert other not in {r.file_id for r in result.statuses}
                else:
                    assert {r.file_id for r in result.statuses} == {key, other, last}
                if change != "current":
                    assert not listener.ready.wait(.2) and amount() == 33
                    assert owner.status_future is poll and not turn.done() and command.call_count == 4
                    return
                assert listener.ready.wait(.8) and amount() == 51
                assert state.adopted.statuses is result.statuses and owner.status_future is None
                assert not turn.done() and command.call_count == 4
                state.refresh_at(state.expires_at)
        finally:
            release.set()
        assert command.call_count == 4 and amount() == 51


@pytest.mark.parametrize("pair", ["one", "two"])
def test_disjoint_queue_precedes_the_unfinished_mirror_poll(tmp_path, pair):
    """A later response cannot grant a discarded request a new owner."""
    with _running_folder(tmp_path, pair) as (controller, key, _, next_key, engine, command, frame, _):
        owner = controller._Controller__lftp_owner
        epoch = controller._Controller__progress_publication_epoch
        model = controller._Controller__model
        listener = _Subscriber(model, key)
        model.add_listener(listener)
        entered, release, sent = Event(), Event(), Event()
        response = frame(42)

        def delayed(*args, **kwargs):
            entered.set()
            assert release.wait(5)
            return response

        command.side_effect = delayed
        try:
            with patch.object(engine, "queue", side_effect=lambda *a, **k: sent.set() or True) as queued, \
                    _blocked(controller) as turn:
                assert entered.wait(1)
                reading = owner.status_future
                reply = _submit(controller, Controller.Command.Action.QUEUE, next_key)
                end = monotonic() + 1
                while monotonic() < end and owner.status_future is reading:
                    Event().wait(.005)
                assert owner.status_future is None and not reading.done()
                assert not sent.is_set() and not turn.done()
                release.set()
                result = reading.result(timeout=2)
                assert result.statuses[0].total_transfer_state.size_local == 42
                assert sent.wait(1) and not turn.done()
                queued.assert_called_once()
                assert 42 not in [size for _, size in listener.records]
        finally:
            release.set()
        with patch.object(controller, "_get_lftp_status_snapshot", return_value=None):
            _drive(controller, lambda: reply)
        assert reply == ["ok"] and command.call_count == 3
        assert controller._Controller__progress_publication_epoch == epoch + 1
        assert 42 not in [size for _, size in listener.records]
