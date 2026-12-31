"""Drive serialized native reads while a separate structural candidate is held."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta
import json
import shutil
from threading import Event
from time import monotonic
from unittest.mock import Mock, patch
from wsgiref.util import setup_testing_defaults

import bottle
import pytest

from controller import Controller, ModelBuilder
from controller.lftp_operation_settlement import LftpCompletion
from model import ModelFile, VersionOnlyModelListener
from tests.unittests.test_controller.test_independent_download_updates import _downloads, _drive, _submit
from tests.unittests.test_controller.test_regular_rebuild_counters import _frame
from web.handler.model_api import ModelApiHandler


def _seed(controller, root, pair, *, queued=False, mirror=False, counterless=False, single=False, initial=None,
          temporary=False, starting_second=False, mirror_pair="one"):
    rows = [("one", "other.bin"), (pair, "second.bin")]
    if single:
        rows.pop()
    keys = [ModelFile.build_file_id(n, p) for p, n in rows]
    model = controller._Controller__model
    waiting = [("one", "waiting.bin"), (pair, "next.bin")]
    if single and queued:
        waiting.pop()
    for p, n in [*rows, *waiting]:
        (root / p / "remote" / n).write_bytes(b"x" * 100)
    controller._Controller__remote_scan_process.run_loop()
    _drive(controller, lambda: all(model.has_root_file(k) for k in keys))
    for key in keys + ([ModelFile.build_file_id(n, p) for p, n in waiting] if queued else []):
        reply = _submit(controller, Controller.Command.Action.QUEUE, key)
        _drive(controller, lambda: reply)
        assert reply == ["ok"]
    if initial is None and not temporary:
        for p, n in rows[:1] if starting_second else rows:
            stage = root / p / "stage" / n
            stage.write_bytes(b"x" * 20)
            stage.with_name(n + ".lftp-pget-status").write_bytes(b"size=100\n0.pos=20\n")
        controller._Controller__local_scan_process.run_loop()
    elif initial is not None:
        initial(rows)
    backend, command = _frame(controller, root, pair)
    if single:
        lines = command.return_value.splitlines(keepends=True)
        command.return_value = "".join(lines[:3] + lines[4:7])
    if counterless:
        measured = command.return_value
        command.return_value = ("".join(line for line in measured.splitlines(keepends=True) if "got " not in line)
                                if counterless == "both" else measured.rsplit("\n", 2)[0] + "\n")
    if queued:
        lines = command.return_value.splitlines(keepends=True)
        lines.insert(3 if single else 4, "\tCommands queued:\n" + "".join(
            f"\t{i}. pget -c {root / p / 'remote' / n} -o {root / p / 'stage'}/\n"
            for i, (p, n) in enumerate(waiting, 1)))
        command.return_value = "".join(lines)
    if mirror:
        lines = command.return_value.splitlines(keepends=True)
        job = f"[5] mirror -c {root / mirror_pair / 'remote' / 'peer'} {root / mirror_pair / 'stage'}/"
        lines.insert(3 if single else 4, f"\t-{job} -- 40/100 (40%)\n")
        lines.append(f" {job}  -- 40/100 (40%)\n")
        lines.append("\\transfer `payload.bin'\n`payload.bin', got 40 of 100 (40%)\n")
        command.return_value = "".join(lines)
    state = controller._lftp_status

    def initial():
        result = backend.poll_transfers()
        assert result.complete and result.healthy
        assert [row.file_id for row in result.statuses if row.file_id in keys] == keys
        assert len(result.statuses) == len(keys) + len(waiting) * queued + mirror
        state.accept_native(result, controller._Controller__progress_publication_epoch, "initial")
        return result.statuses, True

    controller._Controller__model_builder.request_rebuild()
    state.refresh_at()
    with patch.object(controller, "_get_lftp_status_snapshot", initial):
        controller.runtime_turn.run()
    expected = {ModelFile.build_file_id(n, p) for p, n in waiting} if queued else set()
    assert set(controller._Controller__pending_queues) == expected
    assert all(model.get_file(k).is_stoppable is (not temporary and not (starting_second and k == keys[-1]))
               for k in keys)
    assert all(k in controller._Controller__updater._checkpoint_ownership._committed for k in keys)
    if counterless:
        last = next(r for r in state.adopted.statuses if r.file_id == keys[-1])
        assert last.total_transfer_state.size_local is None
        command.return_value = measured
    command.reset_mock()
    return keys, command


def _stream(controller, pair):
    env = {}
    setup_testing_defaults(env)
    bottle.request.bind(env)
    bottle.response.bind()
    reader = ModelApiHandler(controller)._ModelApiHandler__handle_stream(pair)
    assert "event: model-page" in next(reader)
    return reader


@contextmanager
def _blocked(controller, *, deadline=None):
    entered, release = Event(), Event()
    original = ModelBuilder.build_model

    def hold(builder, **kwargs):
        entered.set()
        assert release.wait(6)
        return original(builder, **kwargs)

    controller._lftp_status.refresh_at(deadline)
    controller._Controller__model_builder.request_rebuild()
    with ThreadPoolExecutor(max_workers=1) as pool, patch.object(ModelBuilder, "build_model", hold):
        turn = pool.submit(controller.runtime_turn.run)
        try:
            assert entered.wait(2), turn.exception(0)
            yield turn
        finally:
            release.set()
            turn.result(timeout=3)


@contextmanager
def _blocked_across_poll(controller):
    # A poll due at turn entry can take the guarded worker handoff
    # instead of rendering. Arm the overlap after real cached intake,
    # without extending the receipt's lifetime or bypassing scheduling.
    state = controller._lftp_status
    consume = state.consume

    def arm(*args, **kwargs):
        result = consume(*args, **kwargs)
        assert result.source == "cached_retry" and result.observation.kind == "not_due"
        state.refresh_at(datetime.now() + timedelta(milliseconds=80))
        return result

    assert state.expires_at is not None
    with patch.object(state, "consume", arm), _blocked(controller, deadline=state.expires_at) as turn:
        yield turn


class _Subscriber(VersionOnlyModelListener):
    def __init__(self, model, key):
        self.model = model
        self.key = key
        self.records = []
        self.ready = Event()

    def model_version_published(self, scope_version, version, pair, key):
        if self.key == key:
            row = self.model.downloads.lookup(pair, key).record()
            self.records.append((version, row["transferred_size"]))
            self.ready.set()


def _frame_with_count(frame, count):
    return frame.replace("got 20 of 100 (20%)", f"got {count} of 100 ({count}%)")


@pytest.mark.parametrize("pair", ["one", "two"])
def test_changed_regular_progress_reaches_readers_during_a_held_full_build(tmp_path, pair):
    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, pair)
        key = keys[-1]
        model = controller._Controller__model
        frame = command.return_value
        gates = [Event() for _ in range(3)]
        requests = []
        listener = _Subscriber(model, key)
        model.add_listener(listener)
        fast, slow = _stream(controller, pair), _stream(controller, pair)

        def read(*args, **kwargs):
            i = len(requests)
            requests.append(monotonic())
            if i < len(gates):
                assert gates[i].wait(4)
            return _frame_with_count(frame, min(60, 40 + i * 10))

        command.side_effect = read
        before = controller.get_model_summary(max_age_seconds=0)
        scope = next(row for row in before["path_pairs"] if row["path_pair_id"] == pair)
        try:
            with _blocked(controller) as turn:
                for i, count in enumerate((40, 50, 60)):
                    listener.ready.clear()
                    gates[i].set()
                    assert listener.ready.wait(1), (requests, listener.records)
                    assert not turn.done()
                    update = controller.get_model_root_updates(pair, [key])
                    summary = controller.get_model_summary(max_age_seconds=0)
                    assert update["_global_model_version"] == summary["model_version"] == listener.records[-1][0]
                    record, = update["records"]
                    assert record["transferred_size"] == count
                    totals = next(item for item in summary["path_pairs"] if item["path_pair_id"] == pair)
                    assert totals["transferred_size"] - scope["transferred_size"] == (count - 20) * (2 if pair == "one" else 1)
                    event = json.loads(next(fast).split("data: ", 1)[1])
                    assert next(row for row in event["records"] if row["file_id"] == key)["transferred_size"] == count
                assert len(requests) == 3
            event = json.loads(next(slow).split("data: ", 1)[1])
            assert next(row for row in event["records"] if row["file_id"] == key)["transferred_size"] == 60
            assert model.published_file(key).transferred_size == 60
            state = controller._lftp_status
            consume = state.consume

            def settle(*args, **kwargs):
                intake = consume(*args, **kwargs)
                if intake.fresh_healthy:
                    state.next_poll_at = datetime.now() + timedelta(seconds=5)
                return intake

            with patch.object(state, "consume", settle):
                controller.runtime_turn.run()
            assert state.latest is state.adopted and state.latest is not None
            assert state.latest.statuses[-1].total_transfer_state.size_local == 60
            assert controller._Controller__lftp_owner.status_future is None
            assert len(requests) == 3
            assert model.published_file(key).transferred_size == 60
            assert [v for _, v in listener.records] == sorted(v for _, v in listener.records)
        finally:
            for gate in gates:
                gate.set()
            fast.close()
            slow.close()


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("action", [Controller.Command.Action.QUEUE, Controller.Command.Action.STOP])
@pytest.mark.parametrize("scan", [False, True, "fresh"])
def test_command_reaches_serial_transport_before_unrelated_render_finishes(tmp_path, pair, action, scan):
    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, pair)
        model = controller._Controller__model
        backend = controller._Controller__lftp
        frame = command.return_value
        read = Event()
        sent = Event()
        listener = _Subscriber(model, keys[-1])
        model.add_listener(listener)

        def status(*args, **kwargs):
            assert read.wait(4)
            return _frame_with_count(frame, 40)

        def send(*args, **kwargs):
            sent.set()
            return True

        command.side_effect = status
        queue = action is Controller.Command.Action.QUEUE
        target = ModelFile.build_file_id("waiting.bin", "one") if queue else keys[0]
        if scan:
            previous = controller.scan_authority.snapshot["publication_id"]
            (tmp_path / "two" / "final" / "unrelated.bin").write_bytes(b"new")
            controller._Controller__local_scan_process.prioritize_scan("two")
            controller._Controller__local_scan_process.run_loop()
            if scan == "fresh":
                command.side_effect = None
                controller._lftp_status.refresh_at()
                assert controller._get_lftp_status_snapshot() is None
                assert controller._Controller__lftp_owner.status_future.result(timeout=2).complete
                command.side_effect = status
        with patch.object(backend, "queue" if queue else "kill", side_effect=send) as terminal:
            try:
                with _blocked(controller) as turn:
                    read.set()
                    assert listener.ready.wait(1)
                    assert model.published_file(keys[-1]).transferred_size == 40
                    _submit(controller, action, target)
                    assert sent.wait(1), "command did not reach the native adapter"
                    assert not turn.done()
                    terminal.assert_called_once()
                    invocation = terminal.call_args
                    assert (invocation.args[0] if invocation.args else invocation.kwargs["name"]) == (
                        "waiting.bin" if queue else "other.bin")
            finally:
                read.set()
            assert model.published_file(keys[-1]).transferred_size == 40
            assert all(value == 40 for _, value in listener.records)
            if scan:
                observed = ModelFile.build_file_id("unrelated.bin", "two")
                _drive(controller, lambda: model.has_root_file(observed) and controller.scans.reconciled("two"))
                assert controller.scan_authority.snapshot["publication_id"] > previous
                assert model.published_file(keys[-1]).transferred_size == 40


@pytest.mark.parametrize("case", [
    "zero", "unhealthy", "incomplete", "new_job", "regression", "terminal", "missing", "sidecar",
    "session", "expired", "superseded", "stop", "refresh", "failed",
])
def test_unproved_read_cannot_replace_the_published_owner(tmp_path, case):
    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, "one")
        key = keys[-1]
        model = controller._Controller__model
        owner = controller._Controller__lftp_owner
        state = owner.status
        listener = _Subscriber(model, key)
        model.add_listener(listener)
        backend = controller._Controller__lftp
        frame = command.return_value
        read = Event()
        started = Event()

        def sample(*args, **kwargs):
            started.set()
            assert read.wait(4)
            count = {"zero": 0, "regression": 10, "terminal": 100}.get(case, 40)
            command.return_value = _frame_with_count(frame, count)
            if case == "new_job":
                command.return_value = command.return_value.replace("[4]", "[7]")
            if case == "failed":
                raise RuntimeError("unavailable status")
            result = backend.poll_transfers()
            if case == "incomplete":
                return result._replace(complete=False)
            if case == "unhealthy":
                return result._replace(healthy=False)
            if case == "missing":
                return result._replace(statuses=result.statuses[:1], rows=result.rows[:1])
            return result

        try:
            with patch("controller.transfer_status_runtime.poll_lftp_status", side_effect=sample) as native:
                with _blocked(controller):
                    future = owner.status_future
                    assert future is not None and started.wait(1)
                    if case == "session":
                        controller._Controller__active_scan_process._ScannerProcess__session_token = "new-session"
                    elif case == "sidecar":
                        source = controller._Controller__model_builder.get_local_source_root(key)
                        source.status_sidecar_ready = False
                    elif case == "expired":
                        state.expires_at = datetime.min
                    elif case == "superseded":
                        controller._Controller__invalidate_transfer_status_locked()
                    elif case == "stop":
                        controller._Controller__persist.stopped_file_names.add(key)
                    elif case == "refresh":
                        controller._Controller__progress_publication_epoch += 1
                    read.set()
                    if case == "failed":
                        with pytest.raises(RuntimeError, match="unavailable status"):
                            future.result(timeout=2)
                    else:
                        future.result(timeout=2)
                    assert not listener.ready.wait(.15)
                    assert model.published_file(key).transferred_size == 20
                    native.assert_called_once()
        finally:
            read.set()


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("case", ["steady", "pending", "replacement", "failed", "expired"])
def test_fresh_turn_checks_the_same_owner_before_disjoint_placement(tmp_path, pair, case):
    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, pair)
        key = keys[-1]
        model = controller._Controller__model
        state = controller._lftp_status
        owner = controller._Controller__lftp_owner
        frame = command.return_value
        listener = _Subscriber(model, key)
        model.add_listener(listener)
        # Bind the ordinary incoming poll first. Only the next observation is delayed.
        state.refresh_at()
        assert controller._get_lftp_status_snapshot() is None
        first = owner.status_future
        assert first is not None
        result = first.result(timeout=2)
        assert result.complete and result.healthy
        controller._pending_completions.add(("peer", "one", None))
        started, release = Event(), Event()
        samples = []

        def observe(*args, **kwargs):
            samples.append(monotonic())
            started.set()
            assert release.wait(5)
            if case == "failed":
                raise RuntimeError("native read failed")
            next_frame = _frame_with_count(frame, 40)
            return next_frame.replace("[4]", "[7]") if case == "replacement" else next_frame

        command.side_effect = observe
        # Inspect the placement decision before a due follow-up starts.
        overdue = owner.start_overdue_read
        decisions = []

        def finish(start):
            decisions.append((state.latest, controller._completion_custody().census_current()))
            if case == "steady":
                state.next_poll_at = datetime.now() + timedelta(seconds=1)
            overdue(start)

        try:
            with patch.object(owner, "start_overdue_read", finish), _blocked(controller):
                assert state.adopted.statuses is result.statuses
                original = state.adopted
                expiry = state.expires_at
                assert started.wait(1)
                upcoming = owner.status_future
                assert upcoming is not None and upcoming is not first
                assert state.latest is None
                if case != "pending":
                    if case == "expired":
                        state.expires_at = datetime.min
                    release.set()
                    if case == "failed":
                        with pytest.raises(RuntimeError, match="native read failed"):
                            upcoming.result(timeout=2)
                    else:
                        upcoming.result(timeout=2)
                    assert listener.ready.wait(.3) is (case == "steady")
            if case == "steady":
                assert model.published_file(key).transferred_size == 40
                assert decisions == [(original, True)]
                assert state.latest is state.adopted is original
                assert state.healthy_lease == (expiry, original.epoch)
                assert state.expires_at == expiry
            else:
                assert model.published_file(key).transferred_size == 20
                assert state.latest is None and owner.status_future is upcoming
                assert not controller._completion_custody().census_current()
            assert len(samples) == 1
        finally:
            release.set()


@pytest.mark.parametrize("pair", ["one", "two"])
def test_sustained_observations_leave_an_actual_disjoint_move_runnable(tmp_path, pair):
    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, pair)
        key = keys[-1]
        model = controller._Controller__model
        state = controller._lftp_status
        owner = controller._Controller__lftp_owner
        source = tmp_path / "one" / "remote" / "peer" / "payload.bin"
        stage = tmp_path / "one" / "stage" / "peer"
        final = tmp_path / "one" / "final" / "peer" / "payload.bin"
        stage.mkdir()
        shutil.copy2(source, stage / source.name)
        controller._Controller__local_scan_process.prioritize_scan("one")
        controller._Controller__local_scan_process.run_loop()
        controller._pending_completions.add(("peer", "one", "one"))
        frame = command.return_value
        command.return_value = _frame_with_count(frame, 30)
        state.refresh_at()
        assert controller._get_lftp_status_snapshot() is None
        receipt = owner.status_future.result(timeout=2)
        assert receipt.healthy and receipt.complete
        listener = _Subscriber(model, key)
        model.add_listener(listener)
        sent = []

        def observe(*args, **kwargs):
            sent.append(monotonic())
            return _frame_with_count(frame, min(30 + len(sent) * 10, 70))

        command.side_effect = observe
        with _blocked(controller) as turn:
            assert state.adopted.statuses is receipt.statuses
            assert model.published_file(key).transferred_size == 30
            for level in (40, 50, 60):
                listener.ready.clear()
                assert listener.ready.wait(.6), (sent, listener.records)
                assert listener.records[-1][1] == level
                assert not turn.done() and not final.exists()
        assert model.published_file(key).transferred_size >= 60
        _drive(controller, lambda: final.exists() and not stage.exists())
        assert final.read_bytes() == source.read_bytes()
        values = [size for _, size in listener.records]
        assert values == sorted(values)


@pytest.mark.parametrize("pair", ["one", "two"])
def test_second_fresh_render_keeps_advancing_with_an_ahead_overlay(tmp_path, pair):
    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, pair)
        frame = command.return_value
        key = keys[-1]
        model = controller._Controller__model
        listener = _Subscriber(model, key)
        model.add_listener(listener)
        state = controller._lftp_status
        owner = controller._Controller__lftp_owner
        for before, after in [(30, 40), (50, 60)]:
            command.return_value = _frame_with_count(frame, before)
            state.refresh_at()
            assert owner.status_future is None
            assert controller._get_lftp_status_snapshot() is None
            first = owner.status_future.result(timeout=2)
            command.return_value = _frame_with_count(frame, after)
            with _blocked(controller):
                assert state.adopted.statuses is first.statuses
                listener.ready.clear()
                assert listener.ready.wait(.5), listener.records
                assert listener.records[-1][1] == after
            assert model.published_file(key).transferred_size == after
        assert command.call_count == 4
        values = [size for _, size in listener.records]
        assert values == sorted(values)


def test_failing_version_listener_cannot_starve_the_next_root_or_subscriber(tmp_path):
    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, "one")
        model = controller._Controller__model
        listener = _Subscriber(model, keys[-1])

        class Broken(VersionOnlyModelListener):
            def model_version_published(self, *args):
                raise RuntimeError("observer failed")

        broken = Broken()
        model.add_listener(broken)
        model.add_listener(listener)
        command.return_value = _frame_with_count(command.return_value, 40)
        with _blocked(controller):
            assert listener.ready.wait(.5)
            model.remove_listener(broken)
            assert all(model.published_file(key).transferred_size == 40 for key in keys)
        assert all(model.published_file(key).transferred_size == 40 for key in keys)


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("case", ["queue", "mirror", "changed_queue", "unacknowledged"])
def test_running_rows_beside_queued_or_mirror_jobs(tmp_path, pair, case):
    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, pair, queued=case != "mirror", mirror=case == "mirror")
        key = keys[-1]
        frame = command.return_value
        model = controller._Controller__model
        owner = controller._Controller__lftp_owner
        listener = _Subscriber(model, key)
        model.add_listener(listener)
        command.return_value = _frame_with_count(frame, 50)
        dispatches = controller._Controller__pending_queues
        if case in ("queue", "changed_queue"):
            for name, item in dispatches.items():
                dispatches.acknowledge_queue(name, item, LftpCompletion("accepted"))
                assert dispatches.owns_file_check(name, item.operation_sequence)
        if case == "changed_queue":
            command.return_value = command.return_value.replace("next.bin", "new.bin")
        with _blocked(controller):
            pending = owner.status_future
            assert pending is not None
            result = pending.result(timeout=2)
            assert result.complete and result.healthy
            assert listener.ready.wait(.4) is (case in ("queue", "mirror"))
            if case == "queue":
                command.return_value = _frame_with_count(frame, 60)
                listener.ready.clear()
                assert listener.ready.wait(.4)
                assert listener.records[-1][1] == 60
            else:
                assert owner.status_future is pending and command.call_count == 1
        expected = {"queue": 60, "mirror": 50, "changed_queue": 20, "unacknowledged": 20}
        assert model.published_file(key).transferred_size == expected[case]


@pytest.mark.parametrize("mode", ["disabled", "enabled", "broken", "reset"])
@pytest.mark.parametrize("source", [
    pytest.param("fresh_healthy", id="True"),
    pytest.param("cached_inflight", id="False"),
    pytest.param("cached_retry", id="cached_retry"),
])
def test_preview_diagnostics_are_optional_and_separate_from_adoption(tmp_path, mode, source):
    from common import PerformanceDiagnosticsCollector
    from controller.peer_observation import PeerObservations
    from web.auth_store import ApiKeyStore
    from web.handler.performance_diagnostics import PerformanceDiagnosticsHandler
    from web.web_app import WebApp
    from webtest import TestApp

    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, "one")
        context = controller._Controller__context
        context.args.html_path = str(tmp_path)
        context.performance_diagnostics = diagnostics = PerformanceDiagnosticsCollector(lambda: mode != "disabled")
        diagnostics.duration_generation()
        controller.peer_observations = records = PeerObservations()
        intervals = []

        class Marker:
            def render_publication(self, timing):
                if mode == "broken":
                    intervals.append("failed")
                    raise RuntimeError("unavailable lock diagnostics")
                return self.mark(timing)

            @contextmanager
            def mark(self, timing):
                intervals.append((timing or {}).get("submitted_ns"))
                yield
                intervals.append("finished")

        controller.lock_observations = Marker()
        auth = ApiKeyStore()
        token = auth.create_api_key("test", ["admin"])["secret"]
        app = WebApp(context, controller, auth_store=auth)
        PerformanceDiagnosticsHandler(context, controller).add_routes(app)
        client = TestApp(app, extra_environ={"HTTP_AUTHORIZATION": "Bearer " + token})
        owner = controller._Controller__lftp_owner
        if mode == "broken":
            records.request = Mock(side_effect=RuntimeError("unavailable request sink"))
            records.append_admission = Mock(side_effect=RuntimeError("unavailable admission sink"))
        owner.request_observer = records.request
        fresh = source == "fresh_healthy"
        if fresh:
            owner.status.refresh_at()
            assert controller._get_lftp_status_snapshot() is None
            assert owner.status_future.result(timeout=2).complete
        listener = _Subscriber(controller._Controller__model, keys[-1])
        controller._Controller__model.add_listener(listener)
        command.return_value = _frame_with_count(command.return_value, 40)
        with patch.object(records, "append_preview", wraps=records.append_preview) as emit:
            if mode == "broken":
                emit.side_effect = RuntimeError("observation unavailable")
            deadline = datetime.now() + timedelta(milliseconds=100) if source == "cached_retry" else None
            with _blocked(controller, deadline=deadline):
                assert listener.ready.wait(1)
                accepted = owner.status.adopted.accepted_ns
            assert bool(emit.call_count) is (mode != "disabled")
        assert listener.records[-1][1] == 40
        assert command.call_count == 1 + fresh
        if mode == "broken":
            assert intervals == ["failed"]
            assert records.request.called and records.append_admission.called
        else:
            assert len(intervals) == 2 and intervals[-1] == "finished"
        if mode == "reset":
            diagnostics.reset()
        data = client.get("/server/admin/performance-diagnostics/v1").json
        if mode == "disabled":
            assert "peer_placement" not in data
            return
        events = data["peer_placement"]
        assert events["preview_limit"] == 64
        assert events["admission_limit"] == events["request_limit"] == 128
        assert len(events["native_polls"]) == int(fresh and mode != "reset")
        if mode == "enabled":
            preview, = events["render_previews"]
            times = [int(preview[k]) for k in ("owner_accepted_ns", "submitted_ns", "start_ns", "end_ns",
                                                "preview_started_ns", "preview_published_ns", "observed_ns")]
            assert times == sorted(times) and times[0] == accepted
            assert intervals[0] == preview["submitted_ns"]
            assert preview["changed"] == 2 and preview["fresh_build"] is fresh
            assert preview["render_source"] == source
            admissions = events["render_admissions"]
            assert admissions[0]["phase"] == "capture" and admissions[-1]["phase"] == "release"
            assert all(a["source"] == source and a["render_ns"] == admissions[0]["render_ns"] for a in admissions)
            assert all(a["owner_accepted_ns"] == str(accepted) for a in admissions)
            observed, = [a for a in admissions if a["phase"] == "observe"]
            assert observed["reason"] == "continuing" and observed["eligible"] == 2
            assert observed["submitted_ns"] == preview["submitted_ns"]
            issued = [r for r in events["native_requests"] if r["submitted_ns"] == preview["submitted_ns"]]
            assert [r["phase"] for r in issued] == (["submitted"] if source == "cached_inflight"
                                                     else ["submitted", "taken"])
            assert all(r["epoch"] == preview["epoch"] for r in issued)
            assert ".bin" not in json.dumps([admissions, issued])
            assert ".bin" not in json.dumps(preview) and str(tmp_path) not in json.dumps(preview)
            if source == "cached_inflight":
                generation = diagnostics.duration_generation()
                for i in range(129):
                    records.request(dict(generation=generation, submitted_ns=str(i), ignored="private"), 0, "submitted")
                    records.append_admission(generation, {"skipped": {"queued": 0}, "evidence": {"present": False}})
                bounded = client.get("/server/admin/performance-diagnostics/v1").json["peer_placement"]
                assert len(bounded["native_requests"]) == len(bounded["render_admissions"]) == 128
                assert bounded["native_requests"][0]["submitted_ns"] == "1"
                assert all("ignored" not in item and item["epoch"] == 0 for item in bounded["native_requests"])
                assert bounded["render_admissions"][0]["evidence"]["present"] is False
        else:
            assert not events["render_previews"]
            assert not events["render_admissions"] and not events["native_requests"]


@pytest.mark.parametrize("partial", [False, True])
def test_missing_original_measurement_never_authorizes_a_new_overlay(tmp_path, partial):
    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, "one", counterless=True)
        model = controller._Controller__model
        owner = controller._Controller__lftp_owner
        listener = _Subscriber(model, keys[0])
        model.add_listener(listener)
        before = model.published_file(keys[-1]).transferred_size
        command.return_value = _frame_with_count(command.return_value, 50)
        result = controller._Controller__lftp.poll_transfers()
        assert result.complete and result.healthy
        with patch("controller.transfer_status_runtime.poll_lftp_status",
                   return_value=result._replace(complete=not partial)) as read:
            with _blocked(controller):
                assert owner.status_future.result(timeout=2).complete is not partial
                assert listener.ready.wait(.4) is not partial
                assert model.published_file(keys[-1]).transferred_size == before
                read.assert_called_once()


def test_never_round_live_progress_back_below_the_published_percentage(tmp_path):
    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, "one")
        model = controller._Controller__model
        key = keys[-1]
        # A visible root can already be rounded up from its engine counter.
        original = model.published_file(key)
        rounded = original.detached_snapshot()
        rounded.download_progress = 21
        lookup = model.published_file_with_job_identity

        def shown(k):
            row, job = lookup(k)
            return (rounded if k == key else row), job

        listener = _Subscriber(model, key)
        model.add_listener(listener)
        command.return_value = command.return_value.replace("1.0M/s", "2.0M/s")
        with patch.object(model, "published_file_with_job_identity", shown), _blocked(controller):
            assert controller._Controller__lftp_owner.status_future.result(timeout=2).complete
            assert not listener.ready.wait(.2)
            assert model.published_file(key) is original


@pytest.mark.parametrize("release", ["pending", "failed_build", "late_stop", "restart", "busy_capture"])
def test_next_inflight_render_cannot_replay_an_older_base(tmp_path, release):
    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, "one")
        key = keys[-1]
        model = controller._Controller__model
        owner = controller._Controller__lftp_owner
        listener = _Subscriber(model, key)
        model.add_listener(listener)
        state = owner.status
        state.refresh_at()
        assert controller._get_lftp_status_snapshot() is None
        first = owner.status_future
        assert first.result(timeout=2).complete
        frame = command.return_value
        command.return_value = _frame_with_count(frame, 40)
        with _blocked(controller):
            assert listener.ready.wait(1)
            assert listener.records[-1][1] == 40
        assert owner.status_future is None
        held = Event()
        started = Event()

        def wait(*args, **kwargs):
            started.set()
            assert held.wait(4)
            return _frame_with_count(frame, 60)

        command.side_effect = wait
        state.refresh_at()
        controller._Controller__model_builder.request_rebuild()
        try:
            if release == "failed_build":
                with patch.object(ModelBuilder, "build_model", side_effect=RuntimeError("failed render")):
                    with pytest.raises(RuntimeError, match="failed render"):
                        controller.runtime_turn.run()
            elif release == "busy_capture":
                from controller.render_progress import RenderProgress
                current = RenderProgress.current

                def unavailable(lane):
                    with controller._Controller__command_queue.mutex:
                        return current(lane)

                with patch.object(RenderProgress, "current", unavailable):
                    controller.runtime_turn.run()
            else:
                controller.runtime_turn.run()
            assert started.wait(1)
            pending = owner.status_future
            assert pending is not None and pending is not first
            assert model.published_file(key).transferred_size == 40
            assert all(value == 40 for _, value in listener.records)
            if release == "late_stop":
                controller.transfer_lifecycle.advance(key, explicit_stop=True)
            elif release == "restart":
                owner.begin_closing()
            held.set()
            assert pending.result(timeout=2).complete
            if release in ("restart", "late_stop"):
                assert all(value != 60 for _, value in listener.records)
                assert owner.pending_read(controller._Controller__progress_publication_epoch) is None
            else:
                controller.runtime_turn.run()
                assert model.published_file(key).transferred_size == 60
                assert state.adopted.statuses is pending.result().statuses
        finally:
            held.set()


@pytest.mark.parametrize("pair,single", [("one", True), ("one", False), ("two", False)])
def test_transient_rejection_never_rolls_back_an_established_preview(tmp_path, pair, single):
    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, pair, single=single)
        model = controller._Controller__model
        active = model._Model__active
        original = active._observe
        mutex = controller._Controller__command_queue.mutex
        frame = command.return_value
        owner = controller._Controller__lftp_owner
        subscribers = [_Subscriber(model, key) for key in keys]
        for subscriber in subscribers:
            model.add_listener(subscriber)
        stream = _stream(controller, pair)
        requests, outcomes = [], []
        retry, rejected = Event(), Event()

        def read(*args, **kwargs):
            requests.append(len(requests))
            if len(requests) == 2:
                assert retry.wait(3)
            return _frame_with_count(frame, 40 if len(requests) == 1 else 50)

        def check(key, file, counters, *args):
            if key == keys[-1] and counters.transferred_size == 50:
                # The last admission probe races the actual ingress mutex.
                with mutex:
                    return original(key, file, counters, *args)
            return original(key, file, counters, *args)

        publish = model.publish_active_lftp_root_counters

        def record(*args, **kwargs):
            outcome = publish(*args, **kwargs)
            outcomes.append(outcome)
            if len(outcomes) == 2:
                rejected.set()
            return outcome

        command.side_effect = read
        try:
            with patch.object(active, "_observe", check), patch.object(model, "publish_active_lftp_root_counters", record):
                with _blocked(controller):
                    assert all(listener.ready.wait(1) for listener in subscribers)
                    assert all(model.published_file(key).transferred_size == 40 for key in keys)
                    version = model.version
                    retry.set()
                    assert rejected.wait(1), outcomes
                    assert outcomes == [(set(keys), "accepted"), (set(), "lifecycle_epoch")]
                    pending = owner.status_future
                    assert pending is not None and pending.done()
                    assert [model.published_file(k).transferred_size for k in keys] == [40] * len(keys)
                    assert model.version == version
                    assert all([size for _, size in listener.records] == [40] for listener in subscribers)
                    event = json.loads(next(stream).split("data: ", 1)[1])
                    assert next(row for row in event["records"] if row["file_id"] == keys[-1])["transferred_size"] == 40
            assert all(model.published_file(k).transferred_size == 40 for k in keys)
            assert owner.status_future is pending and len(requests) == 2
            consume = owner.status.consume

            def settle(*args, **kwargs):
                result = consume(*args, **kwargs)
                if result.fresh_healthy:
                    owner.status.next_poll_at = datetime.now() + timedelta(seconds=5)
                return result

            with patch.object(owner.status, "consume", settle):
                controller.runtime_turn.run()
            assert owner.status.adopted.statuses is pending.result().statuses
            assert all(model.published_file(k).transferred_size == 50 for k in keys)
            assert len(requests) == 2
            for listener in subscribers:
                values = [size for _, size in listener.records]
                assert values == sorted(values)
        finally:
            retry.set()
            stream.close()


def test_metadata_repair_does_not_change_the_private_render_iterator(tmp_path):
    from controller.root_render_plan import RootRenderPlan
    from system import SystemFile

    with _downloads(tmp_path) as controller:
        _seed(controller, tmp_path, "one")
        builder = controller._Controller__model_builder
        # A stale scan can still describe a physically absent root while
        # the previous published model has no local copy.
        key = ModelFile.build_file_id("waiting.bin", "one")
        assert not controller._Controller__model.published_file(key).local_present
        stale = SystemFile("waiting.bin", 1)
        stale.path_pair_id = "one"
        builder.set_local_files([stale])
        builder.set_active_files([stale])
        private = builder.fork_render()
        original = RootRenderPlan.active_owner
        entered, release = Event(), Event()

        def held(plan, active):
            if active is stale:
                entered.set()
                assert release.wait(3)
            return original(plan, active)

        with patch.object(RootRenderPlan, "active_owner", held), ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(private.build_model)
            try:
                assert entered.wait(1)
                controller._command_completions().delete_local(key, "one", "waiting.bin")
            finally:
                release.set()
            result.result(timeout=2)
        assert builder.get_local_source_root(key) is None and builder.get_active_source_root(key) is None
        assert private.get_local_source_root(key) is stale and private.get_active_source_root(key) is stale


@pytest.mark.parametrize("pair", ["one", "two"])
def test_not_due_full_reaches_the_active_deadline(tmp_path, pair):
    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, pair)
        frame = command.return_value
        owner = controller._Controller__lftp_owner
        state = owner.status
        model = controller._Controller__model
        listener = _Subscriber(model, keys[-1])
        model.add_listener(listener)
        original, lease = state.adopted, state.healthy_lease
        assert original is state.latest and original.complete
        requested = []
        seen = []
        consume = state.consume

        def intake(*args, **kwargs):
            result = consume(*args, **kwargs)
            seen.append((result.source, result.observation.kind))
            return result

        def read(*args, **kwargs):
            requested.append(datetime.now())
            return _frame_with_count(frame, min(30 + len(requested) * 10, 70))

        command.side_effect = read
        deadline = datetime.now() + timedelta(milliseconds=100)
        with patch.object(state, "consume", intake), _blocked(controller, deadline=deadline) as turn:
            assert seen == [("cached_retry", "not_due")]
            for count in (40, 50):
                assert listener.ready.wait(.65), (requested, listener.records)
                assert not turn.done() and listener.records[-1][1] == count
                assert all(model.published_file(key).transferred_size == count for key in keys)
                listener.ready.clear()
            assert requested[0] >= deadline and len(requested) == 2
        assert state.adopted is original is state.latest
        assert state.healthy_lease == lease and owner.status_future is None
        assert all(model.published_file(key).transferred_size == 50 for key in keys)
        assert all(value >= 40 for _, value in listener.records)


@pytest.mark.parametrize("case", ["retry", "retired", "expiry", "placement", "rescheduled", "expired_session"])
def test_not_due_full_never_supersedes_a_retry_or_ownership_change(tmp_path, case):
    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, "one")
        owner = controller._Controller__lftp_owner
        state = owner.status
        original = state.adopted
        if case == "retry":
            state.retry_active = True
        elif case == "retired":
            state.latest = None
        elif case == "expiry":
            state.expires_at = datetime.min
            state.healthy_lease = (state.expires_at, original.epoch)
        elif case == "placement":
            owner.placement_turn_due = True
        deadline = datetime.now() + timedelta(milliseconds=100)
        with _blocked(controller, deadline=deadline):
            if case == "rescheduled":
                state.refresh_at(datetime.now() + timedelta(seconds=5))
            elif case == "expired_session":
                controller._Controller__active_scan_process._ScannerProcess__session_token = "replacement"
            Event().wait(.16)
            assert owner.status_future is None
            command.assert_not_called()
        assert state.adopted is original
        assert all(controller._Controller__model.published_file(key).transferred_size == 20 for key in keys)
        if case == "placement":
            assert owner.placement_turn_due


@pytest.mark.parametrize("case", ["missing", "placement", "counter", "stale", "projection", "cancel"])
def test_optional_render_refusals_bind_to_the_exact_read(tmp_path, case):
    from common import PerformanceDiagnosticsCollector
    from controller.peer_observation import PeerObservations

    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, "one")
        context = controller._Controller__context
        context.performance_diagnostics = diagnostics = PerformanceDiagnosticsCollector(lambda: True)
        generation = diagnostics.duration_generation()
        owner = controller._Controller__lftp_owner
        controller.peer_observations = records = PeerObservations()
        owner.request_observer = records.request
        state = owner.status
        if case == "placement":
            state.refresh_at()
            assert controller._get_lftp_status_snapshot() is None
            assert owner.status_future.result(timeout=2).complete
            owner.placement_turn_due = True
        elif case == "missing":
            controller._Controller__invalidate_transfer_status_locked()
        frame = command.return_value
        command.return_value = _frame_with_count(frame, 40)
        if case == "counter":
            command.return_value = _frame_with_count(frame, 0)
        elif case == "stale":
            command.return_value = command.return_value.replace("[4]", "[8]")
        elif case == "projection":
            controller._Controller__model_builder.get_local_source_root(keys[-1]).status_sidecar_ready = False
        with _blocked(controller):
            pending = owner.status_future
            if pending is not None:
                pending.result(timeout=2)
            if case == "cancel":
                controller._Controller__invalidate_transfer_status_locked()
            if case not in ("missing", "placement", "cancel"):
                end = monotonic() + 1
                while monotonic() < end:
                    if any(r["phase"] == "observe" for r in records.snapshot(generation)["render_admissions"]):
                        break
                    Event().wait(.005)
        from tests.unittests.test_controller.test_progress_lock_coverage import _reader
        data = _reader(controller, diagnostics)()["peer_placement"]
        rows = data["render_admissions"]
        requests = data["native_requests"]
        if case == "cancel":
            assert requests[-1]["phase"] == "cancel_requested"
            assert requests[0]["submitted_ns"] == requests[-1]["submitted_ns"]
        elif case in ("missing", "placement"):
            assert rows[0]["reason"] == ("no_origin" if case == "missing" else "placement_turn")
        else:
            row, = [r for r in rows if r["phase"] == "observe" and r["reason"] != "needs_intake"]
            assert row["submitted_ns"] == requests[0]["submitted_ns"]
            assert row["reason"] == ("census_changed" if case == "stale" else "projection")
            if case == "projection":
                assert row["evidence"]["sidecar"] is False
                assert row["evidence"]["recent_matches_prior"] is True
                row["evidence"]["sidecar"] = True
                again = records.snapshot(generation)["render_admissions"]
                assert next(r for r in again if r["phase"] == "observe")["evidence"]["sidecar"] is False
                preview, = data["render_previews"]
                assert preview["submitted_ns"] == row["submitted_ns"] and not preview["continuing"]
                assert [controller._Controller__model.published_file(k).transferred_size for k in keys] == [40, 20]
            else:
                assert not data["render_previews"]
            assert owner.status_future is pending
        assert ".bin" not in json.dumps([rows, requests])
        diagnostics.reset()
        assert not records.snapshot(diagnostics.duration_generation())["render_admissions"]


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("case", [
    "advance", "epoch", "cancel", "retired", "dispatch", "session", "scan", "expiry",
    "stopped", "changed_job", "other_target", "incomplete", "regressed", "terminal",
])
def test_current_regular_peer_survives_queue_epoch_turnover(tmp_path, pair, case):
    from common import PerformanceDiagnosticsCollector
    from controller.peer_observation import PeerObservations

    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, pair, single=True)
        key, = keys
        engine = controller._Controller__lftp
        model = controller._Controller__model
        owner = controller._Controller__lftp_owner
        state = owner.status
        updater = controller._Controller__updater
        controller._Controller__context.performance_diagnostics = metrics = PerformanceDiagnosticsCollector(lambda: True)
        generation = metrics.duration_generation()
        controller.peer_observations = records = PeerObservations()
        owner.request_observer = records.request
        name = "next.bin"
        target = ModelFile.build_file_id(name, pair)
        epoch = controller._Controller__progress_publication_epoch
        original = state.rows[0]
        assert updater._continues_regular_counter(original, False)
        state.next_poll_at = datetime.now() + timedelta(seconds=5)
        sent = Event()
        with patch.object(engine, "queue", side_effect=lambda *a, **k: sent.set() or True) as terminal:
            answer = _submit(controller, Controller.Command.Action.QUEUE, target)
            with patch.object(controller, "_get_lftp_status_snapshot", return_value=None):
                _drive(controller, lambda: answer)
            assert answer == ["ok"] and sent.is_set()
            terminal.assert_called_once()
        assert controller._Controller__progress_publication_epoch == epoch + 1
        assert state.adopted is None and state.latest is None
        assert updater._continues_regular_counter(original, False)
        assert updater._continues_regular_counter(original, True)
        assert owner.status_future is None
        lines = command.return_value.splitlines(keepends=True)
        other = [line.replace("[3]", "[4]").replace("other.bin", name).replace("/one/", f"/{pair}/")
                 for line in lines[2:]]
        lines.extend(other[1:])
        lines.insert(3, other[0].replace("Now executing: ", "-"))
        amount = {"regressed": 10, "terminal": 100}.get(case, 40)
        frame = _frame_with_count("".join(lines), amount)
        if case == "changed_job":
            frame = frame.replace("[3]", "[6]")
        if case == "other_target":
            frame = frame.replace("next.bin", "unlisted.bin")
        if case == "incomplete":
            frame = frame.replace("@host", "@other", 1)
        hold, started = Event(), Event()

        def delayed(*args, **kwargs):
            started.set()
            assert hold.wait(3)
            return frame

        command.side_effect = delayed
        listener = _Subscriber(model, key)
        model.add_listener(listener)
        stream = _stream(controller, "one")
        try:
            with _blocked(controller) as turn:
                pending = owner.status_future
                assert pending is not None and started.wait(1)
                dispatches = controller._Controller__pending_queues
                assert dispatches[target].awaiting_file
                if case == "epoch":
                    controller._Controller__invalidate_transfer_status_locked()
                elif case == "cancel":
                    owner.discard_status(cancel=True)
                elif case == "retired":
                    controller.transfer_lifecycle.advance(key, explicit_stop=True)
                elif case == "dispatch":
                    dispatches.next_sequence(target)
                elif case == "session":
                    controller._Controller__active_scan_process._ScannerProcess__session_token = "new-session"
                elif case == "scan":
                    controller._Controller__active_scan_process.run_loop()
                elif case == "expiry":
                    state.expires_at = datetime.min
                elif case == "stopped":
                    controller._Controller__persist.stopped_file_names.add(key)
                hold.set()
                result = pending.result(timeout=2)
                assert not controller._completion_custody().census_current()
                if case == "advance":
                    assert result.complete and result.healthy and result.positive and not result.exits
                    assert len(result.statuses) == 2 and result.statuses[0].file_id == key
                    assert updater._continues_regular_counter(result.statuses[0], True)
                    assert listener.ready.wait(.5), records.snapshot(generation)["render_admissions"]
                    assert listener.records[-1][1] == 40 and not turn.done()
                    assert owner.status_future is pending and state.latest is None and state.adopted is None
                    event = json.loads(next(stream).split("data: ", 1)[1])
                    assert next(row for row in event["records"] if row["file_id"] == key)["transferred_size"] == 40
                else:
                    if case == "incomplete":
                        assert not result.complete
                    assert not listener.ready.wait(.12)
                    assert model.published_file(key).transferred_size == 20
            assert command.call_count == 1
            if case != "advance":
                assert not records.snapshot(generation)["render_previews"]
                return
            assert model.published_file(key).transferred_size == 40
            from tests.unittests.test_controller.test_progress_lock_coverage import _reader
            data = _reader(controller, metrics)()["peer_placement"]
            preview, = data["render_previews"]
            assert any(r["reason"] == "queue_peer" and r["submitted_ns"] == preview["submitted_ns"]
                       for r in data["render_admissions"])
            assert preview["owner_accepted_ns"] is None and preview["epoch"] == epoch + 1
            assert not preview["continuing"]
            consume = state.consume

            def settle(*args, **kwargs):
                result = consume(*args, **kwargs)
                if result.fresh_healthy:
                    state.next_poll_at = datetime.now() + timedelta(seconds=5)
                return result

            with patch.object(state, "consume", settle):
                controller.runtime_turn.run()
            assert state.latest is state.adopted and state.adopted.statuses is result.statuses
            assert owner.status_future is None and command.call_count == 1
            assert all(value == 40 for _, value in listener.records)
        finally:
            hold.set()
            stream.close()


@pytest.mark.parametrize("pair", ["one", "two"])
def test_automatic_post_queue_poll_advances_the_current_peer(tmp_path, pair):
    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, pair, single=True)
        key, = keys
        engine = controller._Controller__lftp
        model = controller._Controller__model
        owner = controller._Controller__lftp_owner
        state = owner.status
        epoch = controller._Controller__progress_publication_epoch
        target = ModelFile.build_file_id("next.bin", pair)
        initial = command.return_value
        lines = initial.splitlines(keepends=True)
        other = [line.replace("[3]", "[4]").replace("other.bin", "next.bin").replace("/one/", f"/{pair}/")
                 for line in lines[2:]]
        lines.extend(other[1:])
        lines.insert(3, other[0].replace("Now executing: ", "-"))
        advanced = _frame_with_count("".join(lines), 40)
        sent, entered, release = Event(), Event(), Event()
        original = ModelBuilder.build_model
        listener = _Subscriber(model, key)
        model.add_listener(listener)
        command.side_effect = lambda *a, **k: advanced if sent.is_set() else initial

        def held(builder, **kwargs):
            if controller._Controller__progress_publication_epoch == epoch + 1 and owner.status_future is not None:
                entered.set()
                assert release.wait(4)
            return original(builder, **kwargs)

        def advance():
            end = monotonic() + 2
            while not entered.is_set() and monotonic() < end:
                controller._Controller__model_builder.request_rebuild()
                controller.runtime_turn.run()
                Event().wait(.005)

        with patch.object(engine, "queue", side_effect=lambda *a, **k: sent.set() or True) as terminal, \
                patch.object(ModelBuilder, "build_model", held), ThreadPoolExecutor(max_workers=1) as pool:
            answer = _submit(controller, Controller.Command.Action.QUEUE, target)
            turn = pool.submit(advance)
            try:
                assert entered.wait(1), (answer, sent.is_set(), command.call_count)
                pending = owner.status_future
                assert pending is not None and pending.result(timeout=2).complete
                assert pending.result().statuses[0].total_transfer_state.size_local == 40
                end = monotonic() + 1
                while (not listener.records or listener.records[-1][1] != 40) and monotonic() < end:
                    Event().wait(.005)
                assert listener.records and listener.records[-1][1] == 40, (answer, listener.records, command.call_count)
                assert model.published_file(key).transferred_size == 40 and not turn.done()
                assert owner.status_future is pending and state.latest is None
                terminal.assert_called_once()
            finally:
                release.set()
                turn.result(timeout=3)
            assert answer == ["ok"]
            assert model.published_file(key).transferred_size == 40


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("checkpoint, change", [
    (45, "same"), (50, "same"), (54, "same"), (50, "departing"), (50, "zero"), (50, "replacement"),
])
def test_cached_active_scan_preserves_a_newer_regular_measurement(tmp_path, pair, checkpoint, change):
    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, pair)
        key = keys[-1]
        model = controller._Controller__model
        owner = controller._Controller__lftp_owner
        state = owner.status
        builder = controller._Controller__model_builder
        frame = command.return_value
        listener = _Subscriber(model, key)
        model.add_listener(listener)
        active = controller._Controller__active_scanner
        active.set_active_files([("other.bin", "one", "one"), ("second.bin", pair, pair)])

        def scan(size):
            payload = tmp_path / pair / "stage" / "second.bin"
            payload.write_bytes(b"x" * (size + 30))
            payload.with_name("second.bin.lftp-pget-status").write_text(
                f"size=100\n0.pos=20\n0.limit=50\n1.pos={size + 30}\n1.limit=100\n")
            controller._Controller__active_scan_process.run_loop()

        scan(45)
        state.refresh_at()
        command.return_value = _frame_with_count(frame, 48)
        assert controller._get_lftp_status_snapshot() is None
        first = owner.status_future.result(timeout=2)
        assert first.healthy and first.complete
        assert first.statuses[-1].total_transfer_state.size_local == 48
        stream = _stream(controller, pair)
        command.return_value = _frame_with_count(frame, 52)
        # Allow one automatic reading while the first candidate is held.
        with patch("controller.render_progress._ACTIVE_POLL_INTERVAL", timedelta(seconds=5)), _blocked(controller):
            assert state.adopted.statuses is first.statuses
            listener.ready.clear()
            if not listener.records or listener.records[-1][1] != 52:
                assert listener.ready.wait(1), listener.records
            assert listener.records[-1][1] == 52
        assert model.published_file(key).transferred_size == 52
        assert command.call_count == 2
        assert owner.status_future is None
        listener.records.clear()
        scan(checkpoint)
        expected = 0 if change in {"zero", "replacement"} else 57
        response = _frame_with_count(frame, expected)
        if change == "replacement":
            response = response.replace("[4]", "[7]")
        if change == "departing":
            lines = response.splitlines(keepends=True)
            response = "".join(lines[:2] + [lines[3].replace("\t-", "\tNow executing: ")] + lines[7:])
        started, release = Event(), Event()

        def delayed(*args, **kwargs):
            started.set()
            assert release.wait(4)
            return response

        command.side_effect = delayed
        try:
            with _blocked(controller):
                assert started.wait(1)
                pending = owner.status_future
                assert pending is not None
                if change == "departing":
                    # The next poll omits a peer during the build. Its new
                    # census must await normal intake, as in a slot handoff.
                    release.set()
                    assert pending.result(timeout=2).complete
            assert state.adopted.statuses is first.statuses
            assert builder.get_active_source_root(key).status_sidecar_coverage == (checkpoint, 100)
            if checkpoint > 48:
                prior = first.statuses[-1]
                assert not builder.preview_regular(prior, prior, model.get_file(key))
            assert model.published_file(key).transferred_size == 52, listener.records
            assert all(value == 52 for _, value in listener.records)
            event = json.loads(next(stream).split("data: ", 1)[1])
            record = next(row for row in event["records"] if row["file_id"] == key)
            assert record["transferred_size"] == 52
            assert model.published_file(key).download_progress == 52
            assert owner.status_future is pending
            release.set()
            result = pending.result(timeout=2)
            assert result.complete and result.healthy
            assert [r.file_id for r in result.statuses] == ([key] if change == "departing" else keys)
            assert result.statuses[-1].id == (7 if change == "replacement" else 4)
            assert result.statuses[-1].total_transfer_state.size_local == expected
            consume = state.consume

            def last(*args, **kwargs):
                intake = consume(*args, **kwargs)
                state.refresh_at(datetime.now() + timedelta(seconds=5))
                return intake

            with patch.object(state, "consume", last):
                controller.runtime_turn.run()
            assert state.adopted.statuses is result.statuses
            assert command.call_count == 3
            # A replacement starts from the Local scan, without the prior job's overlay.
            assert model.published_file(key).transferred_size == (20 if change == "replacement" else expected)
        finally:
            release.set()
            stream.close()


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("case", [
    "zero", "mixed", "positive", "rescan", "inode", "session", "epoch", "replacement", "reset", "changed_stage",
    "expired", "unready", "new_scan_during_publication", "busy_scan",
])
def test_ready_on_initial_sidecar(tmp_path, pair, case):
    from common import Constants

    with _downloads(tmp_path) as controller:
        model = controller._Controller__model
        active = controller._Controller__active_scanner
        controller._Controller__context.config.lftp.use_temp_file = True
        active._MultiPathActiveScanner__use_temp_file = True
        for scanner in active._MultiPathActiveScanner__scanners.values():
            scanner.set_lftp_temp_suffix(Constants.LFTP_TEMP_FILE_SUFFIX)
        coverage = (20, 20) if case == "positive" else (20, 0) if case in ("mixed", "busy_scan") else (0, 0)

        def initial(rows):
            active.set_active_files([(n, p, p) for p, n in rows])
            for (p, name), count in zip(rows, coverage, strict=True):
                path = tmp_path / p / "stage" / (name + ".lftp")
                path.write_bytes(b"x" * 50)
                path.with_name(path.name + ".lftp-pget-status").write_text(
                    f"size=100\n0.pos={count}\n0.limit=50\n1.pos=50\n1.limit=100\n")
            controller._Controller__active_scan_process.run_loop()

        keys, command = _seed(controller, tmp_path, pair, queued=True, initial=initial)
        dispatches = controller._Controller__pending_queues
        for key, item in dispatches.items():
            dispatches.acknowledge_queue(key, item, LftpCompletion("accepted"))
            assert dispatches.owns_file_check(key, item.operation_sequence)
        builder = controller._Controller__model_builder
        stages = [builder.get_active_source_root(k) for k in keys]
        assert [leaf.status_sidecar_coverage for leaf in stages] == [(n, 100) for n in coverage]
        assert all(builder.get_local_source_root(k) is None for k in keys)
        state = controller._lftp_status
        owner = controller._Controller__lftp_owner
        consume = state.consume

        def once(*args, **kwargs):
            intake = consume(*args, **kwargs)
            state.refresh_at(datetime.now() + timedelta(seconds=5))
            return intake

        frame = command.return_value
        command.return_value = _frame_with_count(frame, 27)
        state.refresh_at()
        assert controller._get_lftp_status_snapshot() is None
        first = owner.status_future.result(timeout=2)
        with patch.object(state, "consume", once):
            controller.runtime_turn.run()
        assert first.complete and state.adopted.statuses is first.statuses
        assert owner.status_future is None and command.call_count == 1
        assert [model.published_file(k).transferred_size for k in keys] == [27, 27]
        listener = _Subscriber(model, keys[-1])
        model.add_listener(listener)
        response = _frame_with_count(frame, 0 if case == "reset" else 34)
        if case == "replacement":
            response = response.replace("[4]", "[7]")
        if case == "changed_stage":
            response = response.replace(str(tmp_path / pair / "stage") + "/", str(tmp_path / pair / "other") + "/")
        command.return_value = response
        if case == "rescan":
            controller._Controller__active_scan_process.run_loop()
        if case == "inode":
            stage = stages[-1]
            device, inode, *rest = stage.active_stat_witness
            stage.active_stat_witness = (device, inode + 1, *rest)
        if case == "epoch":
            controller.transfer_lifecycle.advance(keys[-1])
            assert state.adopted is None
        if case == "session":
            controller._Controller__active_scan_process._ScannerProcess__session_token = "another"
        if case == "expired":
            state.expires_at = datetime.min
        if case == "unready":
            stages[-1].status_sidecar_ready = False
        if case == "new_scan_during_publication":
            publish = model.publish_active_lftp_root_counters

            def after_scan(*args, **kwargs):
                controller._Controller__active_scan_process.run_loop()
                return publish(*args, **kwargs)

            model.publish_active_lftp_root_counters = Mock(side_effect=after_scan)
        if case == "busy_scan":
            release = Event()
            peer = _Subscriber(model, keys[0])
            model.add_listener(peer)

            def wait_for_lock(*args, **kwargs):
                assert release.wait(3)
                return response

            command.side_effect = wait_for_lock
        admitted = case in ("zero", "positive", "mixed")
        with patch("controller.render_progress._ACTIVE_POLL_INTERVAL", timedelta(seconds=5)), _blocked(controller):
            pending = owner.status_future
            assert pending is not None
            if case == "busy_scan":
                with controller._Controller__active_scan_process.root_scan_admission_lock:
                    release.set()
                    assert peer.ready.wait(1) and not listener.ready.is_set()
            result = pending.result(timeout=2)
            if case != "epoch":
                assert state.adopted.statuses is first.statuses
            assert listener.ready.wait(1 if admitted else .4) is admitted
            if case == "new_scan_during_publication":
                model.publish_active_lftp_root_counters.assert_called_once()
            expected = [34, 27] if case in ("inode", "unready", "busy_scan") else [27, 27]
            assert [model.published_file(k).transferred_size for k in keys] == ([34, 34] if admitted else expected)
        assert command.call_count == 2 and owner.status_future is pending
        if admitted or case in ("reset", "busy_scan"):
            with patch.object(state, "consume", once):
                controller.runtime_turn.run()
            assert state.adopted.statuses is result.statuses and command.call_count == 2
            assert [model.published_file(k).transferred_size for k in keys] == ([0, 0] if case == "reset" else [34, 34])
            if case == "reset":
                owners = controller._Controller__updater._checkpoint_ownership
                assert all(owners._committed[key].initial is None for key in keys)


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("excluded", [0, 1])
@pytest.mark.parametrize("checkpoint", ["temporarily_unready", "ahead"])
def test_held_preview_isolates_checkpoint(tmp_path, pair, excluded, checkpoint):
    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, pair)
        refused, eligible = keys[excluded], keys[1 - excluded]
        scope = pair if excluded == 0 else "one"
        model = controller._Controller__model
        builder = controller._Controller__model_builder
        owner = controller._Controller__lftp_owner
        state = owner.status
        prior = state.adopted
        frame = command.return_value
        listen = _Subscriber(model, eligible)
        model.add_listener(listen)
        stream = _stream(controller, scope)
        second, release = Event(), Event()

        def read(*args, **kwargs):
            if command.call_count == 1:
                return _frame_with_count(frame, 40)
            second.set()
            assert release.wait(4)
            return _frame_with_count(frame, 55)

        command.side_effect = read
        try:
            with _blocked(controller) as turn:
                assert second.wait(1)
                assert [model.published_file(k).transferred_size for k in keys] == [40, 40]
                before = controller.get_model_summary(max_age_seconds=0)
                next(stream)
                old = model.active_progress_overlay(refused)
                assert old is not None
                leaf = builder.get_local_source_root(refused)
                if checkpoint == "temporarily_unready":
                    leaf.status_sidecar_ready = False
                else:
                    leaf.status_sidecar_coverage = (65, 100)
                listen.ready.clear()
                pending = owner.status_future
                release.set()
                result = pending.result(timeout=2)
                assert result.healthy and result.complete
                assert [r.total_transfer_state.size_local for r in result.statuses] == [55, 55]
                assert listen.ready.wait(1) and not turn.done()
                assert model.active_progress_overlay(refused) is old
                assert model.published_file(refused).transferred_size == 40
                update = controller.get_model_root_updates(scope, [eligible])
                summary = controller.get_model_summary(max_age_seconds=0)
                assert update["records"][0]["transferred_size"] == 55
                assert update["_global_model_version"] == summary["model_version"] == listen.records[-1][0]
                assert sum(item["transferred_size"] for item in summary["path_pairs"]) - sum(
                    item["transferred_size"] for item in before["path_pairs"]) == 15
                event = json.loads(next(stream).split("data: ", 1)[1])
                assert next(row for row in event["records"] if row["file_id"] == eligible)["transferred_size"] == 55
                assert state.adopted is prior and owner.status_future is pending and command.call_count == 2
                # The private build shares immutable leaves. End the injected
                # transient refusal before letting it consult its inputs.
                if checkpoint == "temporarily_unready":
                    leaf.status_sidecar_ready = True
            assert [model.published_file(k).transferred_size for k in (eligible, refused)] == [55, 40]
            consume = state.consume

            def settle(*args, **kwargs):
                intake = consume(*args, **kwargs)
                state.refresh_at(datetime.now() + timedelta(seconds=5))
                return intake

            with patch.object(state, "consume", settle):
                controller.runtime_turn.run()
            assert state.adopted.statuses is result.statuses and command.call_count == 2
            assert [model.published_file(k).transferred_size for k in keys] == [55, 55]
        finally:
            release.set()
            stream.close()


@pytest.mark.parametrize("scanner", ["active", "local"])
@pytest.mark.parametrize("pair", ["one", "two"])
def test_held_scanner_allows_progress_and_queue_dispatch(tmp_path, scanner, pair):
    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, pair)
        frame = command.return_value
        engine = controller._Controller__lftp
        model = controller._Controller__model
        begin, sent = Event(), Event()
        listener = _Subscriber(model, keys[-1])
        model.add_listener(listener)
        lock = getattr(controller, "_Controller__" + scanner + "_scan_process").root_scan_admission_lock

        def delayed(*args, **kwargs):
            assert begin.wait(3)
            return _frame_with_count(frame, 40)

        command.side_effect = delayed
        target = ModelFile.build_file_id("waiting.bin", "one")
        try:
            with patch.object(engine, "queue", side_effect=lambda *a, **k: sent.set() or True) as terminal, \
                    patch("controller.render_progress._ACTIVE_POLL_INTERVAL", timedelta(seconds=5)), \
                    _blocked(controller) as turn:
                pending = controller._Controller__lftp_owner.status_future
                assert pending is not None
                with lock:
                    begin.set()
                    assert pending.result(timeout=2).complete
                    assert listener.ready.wait(1)
                    assert [model.published_file(k).transferred_size for k in keys] == [40, 40]
                    assert command.call_count == 1
                    _submit(controller, Controller.Command.Action.QUEUE, target)
                    assert sent.wait(1) and not turn.done()
                    terminal.assert_called_once()
                    invocation = terminal.call_args
                    assert (invocation.args[0] if invocation.args else invocation.kwargs["name"]) == "waiting.bin"
        finally:
            begin.set()


@pytest.mark.parametrize("reason", ["overlap", "unknown", "reset", "replacement"])
def test_partial_preview_still_requires_disjoint_positive_owners(tmp_path, reason):
    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, "two")
        model = controller._Controller__model
        builder = controller._Controller__model_builder
        first = _Subscriber(model, keys[0])
        model.add_listener(first)
        builder.get_local_source_root(keys[1]).status_sidecar_ready = False
        pair = controller._Controller__path_pairs_by_id["two"]
        frame = _frame_with_count(command.return_value, 40)
        if reason == "overlap":
            pair.local_path = str(tmp_path / "one" / "stage" / "other.bin")
        elif reason == "unknown":
            pair.enabled = False
        elif reason == "reset":
            frame = _frame_with_count(command.return_value, 0).replace("got 0 of 100 (0%)", "got 40 of 100 (40%)", 1)
        else:
            frame = frame.replace("[4]", "[7]")
        command.return_value = frame
        with _blocked(controller):
            pending = controller._Controller__lftp_owner.status_future
            assert pending is not None
            result = pending.result(timeout=2)
            assert result.complete and result.healthy and result.statuses[0].total_transfer_state.size_local == 40
            assert not first.ready.wait(.3)
            assert [model.published_file(k).transferred_size for k in keys] == [20, 20]
            assert controller._Controller__lftp_owner.status_future is pending and command.call_count == 1


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("case", [
    "ready", "startup", "active", "new_remote", "disabled", "broken", "late", "replacement", "unlisted",
    "retired", "session", "stopped", "changed_sequence", "settings", "failed", "incomplete", "handoff",
    "ingress", "four", "changed_target",
])
def test_ready_queue_poll_overtakes_unpublished_render(tmp_path, pair, case):
    from common import PerformanceDiagnosticsCollector
    from controller.peer_observation import PeerObservations

    with _downloads(tmp_path) as controller:
        startup = case in ("startup", "four")
        keys, command = _seed(controller, tmp_path, pair, counterless=True, temporary=startup)
        owner = controller._Controller__lftp_owner
        engine = controller._Controller__lftp
        model = controller._Controller__model
        builder = controller._Controller__model_builder
        state = owner.status
        target = ModelFile.build_file_id("next.bin", pair)

        def dispatch(key):
            epoch = controller._Controller__progress_publication_epoch
            state.next_poll_at = datetime.now() + timedelta(seconds=5)
            with patch.object(engine, "queue", return_value=True) as terminal:
                answer = _submit(controller, Controller.Command.Action.QUEUE, key)
                with patch.object(controller, "_get_lftp_status_snapshot", return_value=None):
                    _drive(controller, lambda: answer)
                assert answer == ["ok"]
                terminal.assert_called_once()
            assert controller._Controller__progress_publication_epoch == epoch + 1
            assert owner.status_future is None and state.adopted is None

        expected = {*keys, target}
        lines = command.return_value.splitlines(keepends=True)
        queued = "\tCommands queued:\n"
        if case == "four":
            extra = ModelFile.build_file_id("waiting.bin", "one")
            dispatch(extra)
            expected.add(extra)
            queued += (f"\t1. pget -c {tmp_path / 'one' / 'remote' / 'waiting.bin'} "
                       f"-o {tmp_path / 'one' / 'stage'}/\n")
            command.return_value = "".join(lines[:4] + [queued] + lines[4:])
            state.refresh_at()
            assert controller._get_lftp_status_snapshot() is None
            first = owner.status_future.result(timeout=2)
            assert first.complete and first.healthy and len(first.statuses) == 3
            controller.runtime_turn.run()
            assert state.adopted.statuses is first.statuses and command.call_count == 1
            command.reset_mock()
        dispatch(target)
        context = controller._Controller__context
        context.performance_diagnostics = metrics = PerformanceDiagnosticsCollector(lambda: case != "disabled")
        generation = metrics.duration_generation()
        controller.peer_observations = records = PeerObservations()
        owner.request_observer = records.request
        lines.insert(4, queued + f"\t{len(expected) - 2}. pget -c {tmp_path / pair / 'remote' / 'next.bin'} "
                     f"-o {tmp_path / pair / 'stage'}/\n")
        frame = _frame_with_count("".join(lines), 40)
        if case == "replacement":
            frame = frame.replace("[3]", "[7]")
        elif case == "unlisted":
            frame = frame.replace("next.bin", "unlisted.bin")
        elif case == "changed_target":
            frame = frame.replace(str(tmp_path / pair / "stage") + "/", str(tmp_path / pair / "wrong") + "/", 1)
        elif case == "incomplete":
            frame = frame.replace("@host", "@other", 1)
        elif case == "broken":
            records.append_admission = Mock(side_effect=RuntimeError("observation failed"))
        elif case == "active":
            controller._Controller__active_scanner.set_active_files([("other.bin", "one", "one"),
                                                                    ("second.bin", pair, pair)])
            controller._Controller__active_scan_process.run_loop()
        elif case == "new_remote":
            (tmp_path / pair / "remote" / "new.bin").write_bytes(b"added")
            controller._Controller__remote_scan_process.run_loop()
        if startup:
            from common import Constants
            active = controller._Controller__active_scanner
            active._MultiPathActiveScanner__use_temp_file = True
            for scanner in active._MultiPathActiveScanner__scanners.values():
                scanner.set_lftp_temp_suffix(Constants.LFTP_TEMP_FILE_SUFFIX)
            controller._Controller__context.config.lftp.use_temp_file = True
            active.set_active_files([("other.bin", "one", "one"), ("second.bin", pair, pair)])
            for p, n in (("one", "other.bin"), (pair, "second.bin")):
                (tmp_path / p / "stage" / (n + ".lftp")).write_bytes(b"x" * 75)
            controller._Controller__active_scan_process.run_loop()
        admitted = startup or case in ("ready", "active", "new_remote", "disabled", "broken")
        entered = Event()
        polls, visits, finished = [], [], []
        original = ModelBuilder.build_model
        stream = _stream(controller, pair)

        def delayed(*args, **kwargs):
            assert entered.wait(4)
            if case == "failed":
                raise RuntimeError("no response")
            return frame

        def build(current, **kwargs):
            if owner.status_future is None:
                return original(current, **kwargs)
            pending = owner.status_future
            polls.append(pending)
            between = current.between_roots

            def checkpoint():
                if not visits and case != "late":
                    if case == "session":
                        controller._Controller__active_scan_process._ScannerProcess__session_token = "new"
                    if case == "stopped":
                        controller._Controller__persist.stopped_file_names.add(keys[-1])
                    if case == "changed_sequence":
                        controller._Controller__pending_queues.next_sequence(target)
                    if case == "settings":
                        controller._path_pair_refresh.requested = True
                    if case == "handoff":
                        controller._pending_completions.add(("peer", "one", None))
                    entered.set()
                    if case == "failed":
                        with pytest.raises(RuntimeError, match="no response"):
                            pending.result(timeout=2)
                    else:
                        pending.result(timeout=2)
                    if case == "retired":
                        owner.discard_status()
                visits.append(1)
                if between is not None:
                    if case == "ingress":
                        with controller._Controller__command_queue.mutex:
                            between()
                    else:
                        between()

            current.between_roots = checkpoint
            try:
                rendered = original(current, **kwargs)
                finished.append(all(rendered.has_root_file(k) for k in keys))
                return rendered
            finally:
                current.between_roots = between

        command.side_effect = delayed
        state.refresh_at()
        builder.request_rebuild()
        try:
            with patch.object(ModelBuilder, "build_model", build):
                controller.runtime_turn.run()
        finally:
            entered.set()
        pending, = polls
        if case != "failed":
            result = pending.result(timeout=2)
        assert command.call_count == 1
        if not admitted:
            stream.close()
            assert finished == [True] and visits
            assert state.adopted is None
            assert owner.status_future is (None if case == "retired" else pending)
            return
        assert result.complete and result.healthy and {s.file_id for s in result.statuses} == expected
        assert not finished and visits == [1]
        assert owner.status_future is None and state.adopted.statuses is result.statuses
        assert [model.published_file(key).transferred_size for key in keys] == [40, 40]
        update = controller.get_model_root_updates(pair, [keys[-1]])
        if startup:
            assert all(not model.published_file(k).is_stoppable and model.published_file(k).local_size == 0
                       for k in keys)
        assert update["records"][0]["transferred_size"] == 40
        event = json.loads(next(stream).split("data: ", 1)[1])
        assert next(row for row in event["records"] if row["file_id"] == keys[-1])["transferred_size"] == 40
        stream.close()
        if case == "new_remote":
            assert model.has_root_file(ModelFile.build_file_id("new.bin", pair))
        if case not in ("disabled", "broken"):
            proof = records.snapshot(generation)
            assert [r["reason"] for r in proof["render_admissions"]] == ["queue_render", "queue_poll_ready"]
            assert [r["phase"] for r in proof["native_requests"]] == ["submitted", "taken"]
            assert not proof["render_previews"]


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("case", ["steady", "pending", "prior_pending", "session", "superseded", "disabled",
                                  "broken", "reset", "replacement", "move", "consecutive"])
def test_advancing_peer_after_partial_harvest(tmp_path, pair, case):
    from common import PerformanceDiagnosticsCollector
    from controller.peer_observation import PeerObservations
    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, pair, mirror=True, queued=True)
        controller._Controller__context.performance_diagnostics = metrics = PerformanceDiagnosticsCollector(
            lambda: case != "disabled")
        generation = metrics.duration_generation()
        controller.peer_observations = records = PeerObservations()
        if case == "broken":
            records.append_admission = Mock(side_effect=RuntimeError("observation failed"))
        owner = controller._Controller__lftp_owner
        state = owner.status
        model = controller._Controller__model
        listener = _Subscriber(model, keys[-1])
        model.add_listener(listener)
        for key, item in controller._Controller__pending_queues.items():
            controller._Controller__pending_queues.acknowledge_queue(key, item, LftpCompletion("accepted"))
        if case == "prior_pending":
            controller._pending_completions.add(("outside", "one", None))
        frame = command.return_value
        stream = _stream(controller, pair)
        command.return_value = _frame_with_count(frame, 40)
        with _blocked_across_poll(controller):
            assert listener.ready.wait(1)
            pending = owner.status_future
            assert pending is not None
            first = pending.result(timeout=2)
            assert first.complete and first.healthy and len(first.statuses) == 5
            assert model.published_file(keys[-1]).transferred_size == 40
        assert command.call_count == 1 and owner.status_future is pending
        assert owner.placement_turn_due
        next(stream)
        if case == "pending":
            controller._pending_completions.add(("outside", "one", None))
        elif case == "move":
            source = tmp_path / "two" / "remote" / "peer"
            stage = tmp_path / "two" / "stage" / "peer"
            final = tmp_path / "two" / "final" / "peer"
            shutil.copytree(source, stage)
            controller._Controller__local_scan_process.prioritize_scan("two")
            controller._Controller__local_scan_process.run_loop()
            controller._pending_completions.add(("peer", "two", "two"))
        elif case == "session":
            controller._Controller__active_scan_process._ScannerProcess__session_token = "new"
        elif case == "superseded":
            owner.discard_status(refresh=True)
            assert controller._get_lftp_status_snapshot() is None
            pending = owner.status_future
            first = pending.result(timeout=2)
        command.return_value = _frame_with_count(frame, 0 if case == "reset" else 60)
        if case == "replacement":
            command.return_value = command.return_value.replace("[4]", "[7]")
        listener.ready.clear()
        protected = case in ("pending", "prior_pending", "session", "superseded", "move")
        advancing = not protected and case not in ("reset", "replacement")
        with _blocked(controller) as turn:
            assert state.adopted.statuses is first.statuses
            end = monotonic() + (1 if advancing else .3)
            while model.published_file(keys[-1]).transferred_size == 40 and monotonic() < end:
                Event().wait(.005)
            assert not turn.done()
            assert model.published_file(keys[-1]).transferred_size == (60 if advancing else 40)
            assert command.call_count == (1 if protected and case != "superseded" else 2)
            if protected:
                assert owner.status_future is None and state.latest is state.adopted
                assert any(r["reason"] == "placement_turn" for r in records.snapshot(generation)["render_admissions"])
            else:
                successor = owner.status_future
                assert successor is not None and successor is not pending
                second = successor.result(timeout=2)
                assert state.latest is None and second.complete
                if advancing:
                    event = json.loads(next(stream).split("data: ", 1)[1])
                    assert next(r for r in event["records"] if r["file_id"] == keys[-1])["transferred_size"] == 60
        stream.close()
        if case == "move":
            _drive(controller, lambda: final.exists() and not stage.exists())
            assert (final / "payload.bin").read_bytes() == (source / "payload.bin").read_bytes()
        if case == "consecutive":
            assert owner.placement_turn_due and owner.placement_preview is None
            command.return_value = _frame_with_count(frame, 80)
            with _blocked(controller):
                assert state.adopted.statuses is second.statuses
                Event().wait(.2)
                assert command.call_count == 2 and state.latest is state.adopted
            return
        if not protected:
            assert owner.status_future is successor
            consume = state.consume

            def settle(*args, **kwargs):
                result = consume(*args, **kwargs)
                state.refresh_at(datetime.now() + timedelta(seconds=5))
                return result

            with patch.object(state, "consume", settle):
                controller.runtime_turn.run()
            assert state.adopted.statuses is second.statuses and command.call_count == 2
            assert model.published_file(keys[-1]).transferred_size == (0 if case == "reset" else 60)


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("coverage", [
    "ready", "waiting", "unknown", "changed_queue", "reset", "replacement", "dispatch", "inode", "growth", "position",
    "adopted", "late_ingress", "growth_overdue",
])
def test_queue_retains_a_newer_peer_preview(tmp_path, pair, coverage):
    from contextlib import nullcontext

    from common import Constants

    overdue = coverage == "growth_overdue"
    if overdue:
        coverage = "growth"

    with _downloads(tmp_path) as controller:
        active = controller._Controller__active_scanner
        active._MultiPathActiveScanner__use_temp_file = True
        for scanner in active._MultiPathActiveScanner__scanners.values():
            scanner.set_lftp_temp_suffix(Constants.LFTP_TEMP_FILE_SUFFIX)
        controller._Controller__context.config.lftp.use_temp_file = True

        def initial(rows):
            active.set_active_files([(n, p, p) for p, n in rows])
            for p, n in rows:
                root = tmp_path / p / "stage" / (n + ".lftp")
                root.write_bytes(b"x" * 75)
                root.with_name(root.name + ".lftp-pget-status").write_text("size=100\n0.pos=20\n")
            controller._Controller__active_scan_process.run_loop()

        keys, command = _seed(controller, tmp_path, pair, initial=initial)
        owner = controller._Controller__lftp_owner
        model = controller._Controller__model
        engine = controller._Controller__lftp
        state = owner.status
        builder = controller._Controller__model_builder
        third = ModelFile.build_file_id("waiting.bin", "one")
        state.next_poll_at = datetime.now() + timedelta(seconds=5)
        with patch.object(engine, "queue", return_value=True) as terminal:
            answer = _submit(controller, Controller.Command.Action.QUEUE, third)
            with patch.object(controller, "_get_lftp_status_snapshot", return_value=None):
                _drive(controller, lambda: answer)
            assert answer == ["ok"]
            terminal.assert_called_once()
        lines = command.return_value.splitlines(keepends=True)
        lines.insert(4, f"\tCommands queued:\n\t1. pget -c {tmp_path / 'one' / 'remote' / 'waiting.bin'} "
                        f"-o {tmp_path / 'one' / 'stage'}/\n")
        if coverage == "position":
            # A native job ID and a Queue position may have the same number.
            lines = [line.replace("[3]", "[2]") for line in lines]
        command.return_value = frame = "".join(lines)
        lines[4] += f"\t2. pget -c {tmp_path / pair / 'remote' / 'next.bin'} -o {tmp_path / pair / 'stage'}/\n"
        after = "".join(lines)
        if coverage == "changed_queue":
            after = after.replace("waiting.bin", "unlisted.bin")
        if coverage == "replacement":
            after = after.replace("[3]", "[6]")
        state.refresh_at()
        assert controller._get_lftp_status_snapshot() is None
        prior = owner.status_future.result(timeout=2)
        consume = state.consume
        adopted = Event()

        def settle(*args, **kwargs):
            result = consume(*args, **kwargs)
            if result.fresh_healthy:
                state.refresh_at(datetime.now() + timedelta(seconds=5))
                adopted.set()
            return result

        with patch.object(state, "consume", settle):
            controller.runtime_turn.run()
        assert state.adopted.statuses is prior.statuses and command.call_count == 1
        command.reset_mock()
        sent, release = Event(), Event()
        target = ModelFile.build_file_id("next.bin", pair)

        def delayed(*args, **kwargs):
            if sent.is_set():
                assert release.wait(5)
                return _frame_with_count(after, 0 if coverage == "reset" else 70)
            return _frame_with_count(frame, 40)

        command.side_effect = delayed
        listeners = [_Subscriber(model, k) for k in keys]
        for listener in listeners:
            model.add_listener(listener)
        ready = controller.scans.ready
        covered = controller.scans.remote_covered

        def available(file):
            return ready(file) if coverage not in ("waiting", "unknown") or file.file_id not in keys else False

        def remote(file):
            return False if coverage == "unknown" and file.file_id == keys[0] else covered(file)

        with patch.object(engine, "queue", side_effect=lambda *a, **k: sent.set() or True) as terminal, \
                patch.object(controller.scans, "ready", available), patch.object(controller.scans, "remote_covered", remote):
            try:
                (tmp_path / pair / "remote" / "new.bin").write_bytes(b"added")
                controller._Controller__remote_scan_process.run_loop()
                with _blocked(controller):
                    assert all(listener.ready.wait(1) for listener in listeners)
                    assert [model.published_file(k).transferred_size for k in keys] == [40, 40]
                    answer = _submit(controller, Controller.Command.Action.QUEUE, target)
                    assert sent.wait(1)
                terminal.assert_called_once()
                _drive(controller, lambda: answer and owner.status_future is not None)
                assert answer == ["ok"]
                if coverage in ("inode", "growth"):
                    root = tmp_path / "one" / "stage" / "other.bin.lftp"
                    if coverage == "inode":
                        alternate = root.with_suffix(".new")
                        alternate.write_bytes(root.read_bytes())
                        alternate.replace(root)
                    else:
                        root.write_bytes(b"x" * 85)
                        root.with_name(root.name + ".lftp-pget-status").write_text("size=100\n0.pos=46\n")
                    controller._Controller__active_scan_process.run_loop()
                builder.request_rebuild()
                controller.runtime_turn.run()
                rejected = coverage in ("unknown", "inode")
                assert [model.published_file(k).transferred_size for k in keys] == [
                    20 if rejected else 40, 40,
                ]
                for listener in listeners[int(rejected):]:
                    assert all(size == 40 for _, size in listener.records)
                if coverage not in ("waiting", "unknown", "adopted", "late_ingress"):
                    for listener in listeners:
                        listener.ready.clear()
                    stream = _stream(controller, pair)
                    # Keep the scripted preview pending until the next turn.
                    # The overdue case instead holds the rebuild through the
                    # real poll deadline and checks intake before release.
                    interval = nullcontext() if overdue else patch(
                        "controller.render_progress._ACTIVE_POLL_INTERVAL", timedelta(seconds=5)
                    )
                    adopted.clear()
                    with interval, patch.object(state, "consume", settle), _blocked(controller) as turn:
                        pending = owner.status_future
                        epoch = controller._Controller__progress_publication_epoch
                        assert owner.pending_read(epoch).future is pending
                        if coverage == "dispatch":
                            controller._Controller__pending_queues.next_sequence(third)
                        release.set()
                        result = pending.result(timeout=2)
                        # The worker may start this request after we release it.
                        calls = command.call_count
                        assert command.call_args.args == ("jobs -v",)
                        assert result.complete and result.healthy and len(result.statuses) == 4
                        if coverage in ("ready", "growth", "position"):
                            assert all(listener.ready.wait(.5) for listener in listeners)
                            assert [model.published_file(k).transferred_size for k in keys] == [70, 70]
                            event = json.loads(next(stream).split("data: ", 1)[1])
                            assert any(row["transferred_size"] == 70 for row in event["records"])
                        else:
                            assert not listeners[0].ready.wait(.08)
                            assert [model.published_file(k).transferred_size for k in keys] == [
                                20 if coverage == "inode" else 40, 40,
                            ]
                        if overdue:  # Keep the older render held until intake.
                            assert adopted.wait(2)
                            assert state.adopted.statuses is result.statuses
                            assert command.call_count == calls
                        else:
                            assert owner.status_future is pending and state.adopted is None
                        assert not turn.done()
                    stream.close()
            finally:
                release.set()
        if coverage == "inode" or overdue:
            # The inode replacement vetoes preview. The overdue preview was
            # consumed during the rebuild. Both use the original receipt.
            assert owner.status_future is None
            assert command.call_count == calls
            fresh = result
        else:
            fresh = owner.status_future.result(timeout=2)
            calls = command.call_count
            with patch.object(state, "consume", settle):
                if coverage in ("adopted", "late_ingress"):
                    active_rows = model._Model__active
                    observe = active_rows._observe
                    checks = []

                    def check(key, file, counters, *args):
                        if counters.transferred_size == 70:
                            checks.append(key)
                            if len(checks) == 2 and coverage == "late_ingress":
                                with controller._Controller__command_queue.mutex:
                                    return observe(key, file, counters, *args)
                        return observe(key, file, counters, *args)

                    with patch.object(active_rows, "_observe", check), _blocked(controller) as turn:
                        assert not turn.done() and state.adopted.statuses is fresh.statuses
                        assert len(checks) == 2 and set(checks) == set(keys)
                        expected = 70 if coverage == "adopted" else 40
                        assert [model.published_file(k).transferred_size for k in keys] == [expected] * 2
                        assert owner.status_future is None and state.latest is state.adopted
                else:
                    controller.runtime_turn.run()
            assert command.call_count == calls
        assert fresh.complete and fresh.healthy and len(fresh.statuses) == 4
        assert state.adopted.statuses is fresh.statuses
        assert [model.published_file(k).transferred_size for k in keys] == ([0, 0] if coverage == "reset" else [70, 70])
        if coverage != "reset":
            for listener in listeners[int(rejected):]:
                values = [size for _, size in listener.records]
                assert values == sorted(values)


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("change", [
    "steady", "queue", "stop", "shutdown", "retired", "stale_scan", "session", "expired", "missing",
    "changed_job", "reset", "delayed", "failed", "different_pending",
])
def test_placement_turn_does_not_hold_continuing_regular_progress(tmp_path, pair, change):
    from common import PerformanceDiagnosticsCollector
    from controller.automatic_placement import regular_authority
    from controller.peer_observation import PeerObservations

    with _downloads(tmp_path) as controller:
        (tmp_path / pair / "remote" / "new.bin").write_bytes(b"new")
        keys, command = _seed(controller, tmp_path, pair, starting_second=True)
        controller._Controller__context.performance_diagnostics = metrics = PerformanceDiagnosticsCollector(lambda: True)
        generation = metrics.duration_generation()
        controller.peer_observations = records = PeerObservations()
        owner = controller._Controller__lftp_owner
        state = owner.status
        model = controller._Controller__model
        listener = _Subscriber(model, keys[0])
        model.add_listener(listener)
        frame = command.return_value
        controller.placement_continuity.synchronize()
        completions = controller._pending_completions
        authority = regular_authority(controller, completions)
        for job, (name, p) in enumerate((("waiting.bin", "one"), ("next.bin", pair)), 17):
            key = ModelFile.build_file_id(name, p)
            completions.add((name, p, None))
            completions.regular.retire(key, name, p, (job, "pget"), authority.binding(key, p))
        stage = tmp_path / pair / "stage" / "second.bin"
        stage.write_bytes(b"x" * 20)
        stage.with_name("second.bin.lftp-pget-status").write_bytes(b"size=100\n0.pos=20\n")
        controller._Controller__local_scan_process.run_loop()
        command.return_value = _frame_with_count(frame, 40)
        with _blocked_across_poll(controller):
            assert listener.ready.wait(1), records.snapshot(generation)["render_admissions"]
            pending = owner.status_future
            first = pending.result(timeout=2)
            assert model.published_file(keys[0]).transferred_size == 40
        assert command.call_count == 1 and owner.status_future is pending and owner.placement_turn_due
        payload = tmp_path / "one" / "stage" / "waiting.bin"
        final = tmp_path / "one" / "final" / "waiting.bin"
        shutil.copy2(tmp_path / "one" / "remote" / "waiting.bin", payload)
        active = controller._Controller__active_scan_process
        completions.regular.schedule(authority, controller._Controller__active_scanner.set_pending_regular_requests,
                                     active.force_scan)
        active.run_loop()
        completions.regular.observe(active.pop_latest_result(), active.generation, authority)
        assert completions.regular.current(ModelFile.build_file_id("waiting.bin", "one"), authority)
        controller._Controller__local_scan_process.prioritize_scan("one")
        controller._Controller__local_scan_process.run_loop()
        response = _frame_with_count(frame, 0 if change == "reset" else 60)
        if change == "missing":
            lines = response.splitlines(keepends=True)
            response = "".join(lines[:3] + lines[4:7])
        elif change == "changed_job":
            response = response.replace("[4]", "[8]")
        elif change == "different_pending":
            completions.add(("outside", "one", None))
        entered, release, sent = Event(), Event(), Event()

        def delayed(*args, **kwargs):
            entered.set()
            assert release.wait(5)
            if change == "failed":
                raise RuntimeError("no response")
            return response

        command.side_effect = delayed
        stream = _stream(controller, "one")
        try:
            with _blocked(controller) as turn:
                assert state.adopted.statuses is first.statuses
                assert all(model.published_file(k).is_stoppable for k in keys)
                if change == "different_pending":
                    assert not entered.wait(.2) and command.call_count == 1
                    assert state.latest is state.adopted
                    return
                assert entered.wait(1), records.snapshot(generation)["render_admissions"]
                current = owner.status_future
                assert current is not None and current is not pending
                assert not controller._completion_custody().census_current()
                assert state.latest is None and not final.exists()
                if change == "shutdown":
                    owner.begin_closing()
                elif change == "retired":
                    completions.regular.discard(ModelFile.build_file_id("waiting.bin", "one"))
                elif change == "stale_scan":
                    active.run_loop()
                elif change == "session":
                    active._ScannerProcess__session_token = "new"
                elif change == "expired":
                    state.expires_at = datetime.min
                if change != "delayed":
                    release.set()
                    if change == "failed":
                        with pytest.raises(RuntimeError, match="no response"):
                            current.result(timeout=2)
                    else:
                        result = current.result(timeout=2)
                        assert result.complete and result.healthy
                advancing = change in ("steady", "queue", "stop")
                if advancing:
                    end = monotonic() + 1
                    while owner.status_future is not None and monotonic() < end:
                        Event().wait(.005)
                    assert [model.published_file(k).transferred_size for k in keys] == [60, 60]
                    assert state.latest is state.adopted and owner.status_future is None
                    assert controller._completion_custody().census_current()
                    event = json.loads(next(stream).split("data: ", 1)[1])
                    assert any(row["file_id"] == keys[0] and row["transferred_size"] == 60 for row in event["records"])
                else:
                    Event().wait(.08)
                    assert model.published_file(keys[0]).transferred_size == 40
                    assert state.latest is None and owner.status_future is current
                    assert not controller._completion_custody().census_current()
                assert not turn.done() and not final.exists() and command.call_count == 2
                assert state.adopted.statuses is first.statuses
                if change in ("queue", "stop"):
                    queue = change == "queue"
                    action = Controller.Command.Action.QUEUE if queue else Controller.Command.Action.STOP
                    target = ModelFile.build_file_id("new.bin", pair) if queue else keys[1]
                    with patch.object(controller._Controller__lftp, "queue" if queue else "kill",
                                      side_effect=lambda *a, **k: sent.set() or True) as terminal:
                        _submit(controller, action, target)
                        assert sent.wait(1) and not turn.done()
                        terminal.assert_called_once()
        finally:
            release.set()
            stream.close()
        if change == "steady":
            assert final.read_bytes() == b"x" * 100 and not payload.exists()
            assert [model.published_file(k).transferred_size for k in keys] == [60, 60]
        elif change in ("reset", "changed_job", "missing", "delayed"):
            assert not final.exists() and payload.exists()
            assert owner.placement_turn_due and owner.placement_preview is None
            assert owner.status_future is current
            adopted = current.result(timeout=2)
            with _blocked(controller):
                assert state.adopted.statuses is adopted.statuses
                Event().wait(.15)
                assert command.call_count == 2
            assert model.published_file(keys[0]).transferred_size == (0 if change == "reset" else 60)


@pytest.mark.parametrize("pair,change", [
    (pair, change) for pair in ("one", "two") for change in (
        "steady", "move", "growing", "inode", "changed_job", "zero", "lower", "terminal",
        "pending", "expired", "extra_credit", "sidecar", "later_scan", "epoch", "stop",
    )
] + [("one", "single")])
def test_adopt_a_returning_regular_counter_before_placement(tmp_path, pair, change):
    from dataclasses import replace
    from common import Constants

    with _downloads(tmp_path) as controller:
        active = controller._Controller__active_scanner
        active._MultiPathActiveScanner__use_temp_file = True
        for scanner in active._MultiPathActiveScanner__scanners.values():
            scanner.set_lftp_temp_suffix(Constants.LFTP_TEMP_FILE_SUFFIX)
        controller._Controller__context.config.lftp.use_temp_file = True

        def initial(rows):
            active.set_active_files([(n, p, p) for p, n in rows])
            for p, n in rows:
                root = tmp_path / p / "stage" / (n + ".lftp")
                root.write_bytes(b"x" * 75)
                root.with_name(root.name + ".lftp-pget-status").write_text("size=100\n0.pos=20\n")
            controller._Controller__active_scan_process.run_loop()

        keys, command = _seed(controller, tmp_path, pair, initial=initial, single=change == "single")
        controller._pending_completions.add(("peer", "one", "one"))
        owner = controller._Controller__lftp_owner
        state = owner.status
        model = controller._Controller__model
        builder = controller._Controller__model_builder
        frame = command.return_value
        entered, release = Event(), Event()

        def delayed(*args, **kwargs):
            if command.call_count == 1:
                return _frame_with_count(frame, 40)
            entered.set()
            assert release.wait(5)
            response = _frame_with_count(frame, 60)
            if change == "changed_job":
                return response.replace("[3]", "[8]")
            count = {"zero": 0, "lower": 30, "terminal": 100}.get(change, 60)
            return response.replace("got 60 of 100 (60%)", f"got {count} of 100 ({count}%)", 1)

        command.side_effect = delayed
        try:
            with _blocked_across_poll(controller):
                assert entered.wait(1)
                assert [model.published_file(k).transferred_size for k in keys] == [40] * len(keys)
            # The worker may signal entry before submit() binds its future.
            pending = owner.status_future
            assert pending is not None and not pending.done()
        finally:
            release.set()
        second = pending.result(timeout=2)
        assert owner.placement_turn_due and owner.placement_preview is None
        assert command.call_count == 2 and second.complete and second.healthy
        assert all(model.get_file(k).transferred_size == 20 for k in keys)
        if change == "move":
            source = tmp_path / "one" / "remote" / "peer"
            stage = tmp_path / "one" / "stage" / "peer"
            final = tmp_path / "one" / "final" / "peer"
            shutil.copytree(source, stage)
            controller._Controller__local_scan_process.prioritize_scan("one")
            controller._Controller__local_scan_process.run_loop()
        if change in ("growing", "inode", "sidecar", "later_scan"):
            root = tmp_path / "one" / "stage" / "other.bin.lftp"
            if change == "inode":
                alternate = root.with_suffix(".new")
                alternate.write_bytes(root.read_bytes())
                alternate.replace(root)
            amount = {"growing": 50, "later_scan": 65, "sidecar": 0}.get(change, 20)
            root.with_name(root.name + ".lftp-pget-status").write_text(f"size=100\n0.pos={amount}\n")
            controller._Controller__active_scan_process.run_loop()
        if change == "pending":
            controller._pending_completions.add(("other.bin", "one", "one"))
        elif change == "stop":
            controller._Controller__persist.stopped_file_names.add(keys[0])
        elif change == "epoch":
            controller.transfer_lifecycle.epochs[keys[0]] += 1
        elif change == "expired":
            witnesses = controller._Controller__updater._checkpoint_ownership._committed
            witnesses[keys[0]] = replace(witnesses[keys[0]], expiry=datetime.min)
        elif change == "extra_credit":
            project = builder.build_read_only_lftp_root_counter_overlays

            def altered(*args, **kwargs):
                result = project(*args, **kwargs)
                if result and keys[0] in result:
                    result[keys[0]] = replace(result[keys[0]], transferred_size=75)
                return result

            builder.build_read_only_lftp_root_counter_overlays = altered
        listeners = [_Subscriber(model, k) for k in keys]
        for listener in listeners:
            model.add_listener(listener)
        stream = _stream(controller, pair)
        advancing = change in ("steady", "move", "single", "growing")
        with _blocked(controller) as turn:
            assert not turn.done() and state.adopted.statuses is second.statuses
            assert state.latest is state.adopted and owner.status_future is None
            assert command.call_count == 2
            assert model.published_file(keys[0]).transferred_size == (60 if advancing else 40)
            if change != "stop":
                assert model.published_file(keys[-1]).transferred_size == 60
                assert controller.get_model_root_updates(pair, [keys[-1]])["records"][0]["transferred_size"] == 60
                assert controller._completion_custody().census_current()
                event = json.loads(next(stream).split("data: ", 1)[1])
                assert any(row["file_id"] == keys[-1] and row["transferred_size"] == 60 for row in event["records"])
            if change == "move":
                assert not final.exists()
        stream.close()
        if change == "move":
            # Private copy completion may be delivered on a later turn.
            command.side_effect = None
            command.return_value = _frame_with_count(frame, 60)
            _drive(controller, lambda: final.exists() and not stage.exists())
            assert not stage.exists() and (final / "payload.bin").read_bytes() == (source / "payload.bin").read_bytes()
        if advancing:
            assert all(model.published_file(k).transferred_size == 60 for k in keys)
            for listener in listeners:
                assert listener.records and all(value == 60 for _, value in listener.records)
        if change == "zero":
            assert model.published_file(keys[0]).transferred_size == 0


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("change", [
    "steady", "revoked", "unacknowledged", "pending", "stopped", "missing", "extra", "late",
    "overlap", "stale_scan", "late_scan", "replacement", "regression", "command", "session",
])
def test_fresh_regular_progress_during_queued_peer_rebuild(tmp_path, pair, change):
    from controller import transfer_progress_publication as publication
    from controller.queue_dispatch_registry import PendingQueueDispatch

    with _downloads(tmp_path) as controller:
        (tmp_path / "one" / "remote" / "extra.bin").write_bytes(b"extra")
        keys, command = _seed(controller, tmp_path, pair, queued=True)
        owner = controller._Controller__lftp_owner
        state = owner.status
        model = controller._Controller__model
        builder = controller._Controller__model_builder
        queued = controller._Controller__pending_queues
        for key, dispatch in queued.items():
            queued.acknowledge_queue(key, dispatch, LftpCompletion("accepted"))
            assert queued.owns_file_check(key, dispatch.operation_sequence)
        waiting = ModelFile.build_file_id("waiting.bin", "one")
        dispatch = queued[waiting]
        command.return_value = _frame_with_count(command.return_value, 40)
        if change == "replacement":
            command.return_value = command.return_value.replace("[3]", "[8]")
        if change == "regression":
            command.return_value = command.return_value.replace("got 40 of 100 (40%)", "got 10 of 100 (10%)", 1)
        if change == "missing":
            command.return_value = command.return_value.replace("waiting.bin", "different.bin")
        state.refresh_at()
        assert controller._get_lftp_status_snapshot() is None
        fresh = owner.status_future.result(timeout=2)
        assert fresh.complete and fresh.healthy and len(fresh.statuses) == 4
        if change == "revoked":
            queued.next_sequence(waiting)
        elif change == "unacknowledged":
            dispatch.acknowledged = False
        elif change == "pending":
            controller._pending_completions.add(("waiting.bin", "one", None))
        elif change == "stopped":
            controller._Controller__persist.stopped_file_names.add(waiting)
        elif change == "extra":
            extra = ModelFile.build_file_id("extra.bin", "one")
            attempt = PendingQueueDispatch(monotonic(), "extra.bin", "one", submission_started=True,
                                           acknowledged=True, operation_sequence=queued.next_sequence(extra))
            assert queued.reserve(extra, attempt)
        elif change == "stale_scan":
            controller._Controller__active_scan_process.run_loop()
            controller._Controller__active_scan_process.pop_latest_result()
        configured = publication.queue_transfer_paths
        original = builder.build_read_only_lftp_root_counter_overlays
        projected = []

        def route(file, paths):
            result = configured(file, paths)
            if change == "overlap" and file.file_id == waiting:
                # The waiting Final aliases the first writer's Stage.
                return result[:2] + (configured(model.get_file(keys[0]), paths)[1],)
            return result

        def project(*args, **kwargs):
            result = original(*args, **kwargs)
            projected.append(result)
            if change == "late":
                queued.next_sequence(waiting)
            elif change == "late_scan":
                controller._Controller__active_scan_process.run_loop()
            elif change == "session":
                controller._Controller__active_scan_process._ScannerProcess__session_token = "new"
            return result

        stream = _stream(controller, pair)
        busy = publication.queue_busy
        consume = state.consume

        def settle(*args, **kwargs):
            result = consume(*args, **kwargs)
            if result.fresh_healthy:
                state.refresh_at(state.expires_at)
            return result

        with patch.object(publication, "queue_transfer_paths", route), \
                patch.object(builder, "build_read_only_lftp_root_counter_overlays", project), \
                patch.object(publication, "queue_busy", lambda queue: change == "command" or busy(queue)), \
                patch.object(state, "consume", settle), _blocked(controller) as turn:
            assert state.adopted.statuses is fresh.statuses and state.adopted is state.latest
            assert command.call_count == 1 and owner.status_future is None and not turn.done()
            if change == "extra":
                assert queued.owns_file_check(extra, attempt.operation_sequence)
            if change in ("late", "late_scan", "session"):
                assert projected
            if change in ("steady", "overlap", "replacement", "regression"):
                assert model.published_file(keys[0]).transferred_size == (40 if change == "steady" else 20)
                assert model.published_file(keys[1]).transferred_size == 40
                assert controller.get_model_root_updates(pair, [keys[1]])["records"][0]["transferred_size"] == 40
                event = json.loads(next(stream).split("data: ", 1)[1])
                assert any(row["file_id"] == keys[1] and row["transferred_size"] == 40 for row in event["records"])
                assert queued[waiting] is dispatch and queued.owns_file_check(waiting, dispatch.operation_sequence)
            else:
                assert [model.published_file(k).transferred_size for k in keys] == [20, 20]
        stream.close()
        assert state.adopted.statuses is fresh.statuses and command.call_count == 1
        if change == "steady":
            assert [model.published_file(k).transferred_size for k in keys] == [40, 40]


@pytest.mark.parametrize("pair,change", [
    (pair, change) for pair in ("one", "two") for change in (
        "steady", "initial_zero", "overlap", "stop", "changed_queue", "replacement", "changed_mirror",
        "zero", "late_epoch", "session", "expired", "scan", "source", "disabled",
    )
] + [("one", "two_slots")])
def test_fresh_mixed_render_reuses_a_verified_base(tmp_path, pair, change):
    from common import Constants, PerformanceDiagnosticsCollector
    from controller import render_progress
    from controller.peer_observation import PeerObservations

    with _downloads(tmp_path) as controller:
        def initial(rows):
            active = controller._Controller__active_scanner
            controller._Controller__context.config.lftp.use_temp_file = True
            active._MultiPathActiveScanner__use_temp_file = True
            for scanner in active._MultiPathActiveScanner__scanners.values():
                scanner.set_lftp_temp_suffix(Constants.LFTP_TEMP_FILE_SUFFIX)
            active.set_active_files([(n, p, p) for p, n in rows])
            for p, name in rows:
                root = tmp_path / p / "stage" / (name + ".lftp")
                root.write_bytes(b"x" * 50)
                root.with_name(root.name + ".lftp-pget-status").write_text(
                    "size=100\n0.pos=0\n0.limit=50\n1.pos=50\n1.limit=100\n")
            controller._Controller__active_scan_process.run_loop()

        startup = change in ("initial_zero", "two_slots")
        keys, command = _seed(controller, tmp_path, pair, queued=True, mirror=True, single=change == "two_slots",
                              initial=initial if startup else None)
        controller._Controller__context.performance_diagnostics = metrics = PerformanceDiagnosticsCollector(
            lambda: change != "disabled")
        generation = metrics.duration_generation()
        controller.peer_observations = records = PeerObservations()
        model = controller._Controller__model
        owner = controller._Controller__lftp_owner
        state = owner.status
        queued = controller._Controller__pending_queues
        for key, dispatch in queued.items():
            queued.acknowledge_queue(key, dispatch, LftpCompletion("accepted"))
        frame = command.return_value
        command.return_value = _frame_with_count(frame, 40)
        listener = _Subscriber(model, keys[-1])
        model.add_listener(listener)
        with _blocked(controller):
            assert listener.ready.wait(1)
            pending = owner.status_future
            first = pending.result(timeout=2)
            assert first.healthy and first.complete and len(first.statuses) == (3 if change == "two_slots" else 5)
        assert command.call_count == 1 and owner.status_future is pending and not owner.placement_turn_due
        assert model.get_file(keys[-1]).transferred_size == 20
        assert model.published_file(keys[-1]).transferred_size == 40
        if startup:
            assert model.published_file(keys[-1]).local_size == 0
        response = _frame_with_count(frame, 0 if change == "zero" else 60)
        if change == "replacement":
            response = response.replace("[4]", "[8]")
        if change == "changed_mirror":
            response = response.replace("[5]", "[9]")
        entered, release = Event(), Event()

        def delayed(*args, **kwargs):
            entered.set()
            assert release.wait(4)
            return response

        def paths(file, roots):
            route = configured(file, roots)
            if change == "overlap" and file.file_id == mirror:
                return route[:2] + (configured(model.get_file(keys[0]), roots)[1],)
            return route

        mirror = ModelFile.build_file_id("peer", "one")
        configured = render_progress.queue_transfer_paths
        command.side_effect = delayed
        stream = _stream(controller, pair)
        listener.ready.clear()
        advancing = change in ("steady", "initial_zero", "overlap", "disabled", "two_slots")
        try:
            with patch.object(render_progress, "queue_transfer_paths", paths), _blocked(controller) as turn:
                assert state.adopted.statuses is first.statuses
                assert entered.wait(1), records.snapshot(generation)["render_admissions"]
                if change == "stop":
                    controller._Controller__persist.stopped_file_names.add(keys[-1])
                elif change == "changed_queue":
                    queued.next_sequence(next(iter(queued)))
                elif change == "session":
                    controller._Controller__active_scan_process._ScannerProcess__session_token = "new"
                elif change == "late_epoch":
                    controller.transfer_lifecycle.epochs[keys[-1]] += 1
                elif change == "expired":
                    state.expires_at = datetime.min
                elif change == "scan":
                    controller._Controller__active_scan_process.run_loop()
                elif change == "source":
                    controller._Controller__model_builder.get_local_source_root(keys[-1]).status_sidecar_ready = False
                release.set()
                assert listener.ready.wait(.55 if advancing else .09) is advancing, records.snapshot(generation)
                assert not turn.done() and command.call_count == 2
                followup = owner.status_future
                assert followup is not None and followup is not pending
                second = followup.result(timeout=2)
                assert second.complete and second.healthy
                assert state.adopted.statuses is first.statuses and state.latest is None
                assert not controller._completion_custody().census_current()
                assert model.published_file(keys[-1]).transferred_size == (60 if advancing else 40)
                if change == "overlap":
                    assert model.published_file(keys[0]).transferred_size == 40
                if advancing:
                    event = json.loads(next(stream).split("data: ", 1)[1])
                    assert any(row["file_id"] == keys[-1] and row["transferred_size"] == 60 for row in event["records"])
        finally:
            release.set()
            stream.close()
        if advancing or change == "zero":
            assert owner.status_future is followup
            assert model.published_file(keys[-1]).transferred_size == (60 if advancing else 40)
            consume = state.consume

            def settle(*args, **kwargs):
                result = consume(*args, **kwargs)
                if result.fresh_healthy:
                    state.refresh_at(state.expires_at)
                return result

            with patch.object(state, "consume", settle), _blocked(controller):
                assert state.adopted.statuses is second.statuses
            assert command.call_count == 2
            assert model.published_file(keys[-1]).transferred_size == (60 if advancing else 0)
        if advancing:
            values = [size for _, size in listener.records]
            assert values == sorted(values)


def _stage_backed_jobs(controller, tmp_path, pair, *, initial=False, waiting=2, repair=False):
    from common import Constants

    active = controller._Controller__active_scanner
    controller._Controller__context.config.lftp.use_temp_file = True
    active._MultiPathActiveScanner__use_temp_file = True
    for scanner in active._MultiPathActiveScanner__scanners.values():
        scanner.set_lftp_temp_suffix(Constants.LFTP_TEMP_FILE_SUFFIX)

    def checkpoint(rows):
        active.set_active_files([(n, p, p) for p, n in rows])
        for p, n in rows:
            path = tmp_path / p / "stage" / (n + ".lftp")
            path.write_bytes(b"x" * 75)
            path.with_name(path.name + ".lftp-pget-status").write_text("size=100\n0.pos=20\n")
        controller._Controller__active_scan_process.run_loop()

    keys, command = _seed(controller, tmp_path, pair, counterless="both", temporary=not initial,
                          initial=checkpoint if initial else None)
    state = controller._lftp_status
    model = controller._Controller__model
    assert all(r.total_transfer_state.size_local is None for r in state.rows)
    if repair:
        sidecar = tmp_path / "one" / "stage" / "other.bin.lftp.lftp-pget-status"
        sidecar.write_bytes(b"size=-2\n0.pos=0\n")
        active.set_active_files([("other.bin", "one", "one"), ("second.bin", pair, pair)])
        controller._Controller__active_scan_process.run_loop()
        measured = command.return_value
        command.return_value = "".join(line for line in measured.splitlines(keepends=True) if "got " not in line)
        state.refresh_at()
        assert controller._get_lftp_status_snapshot() is None
        pending = controller._Controller__lftp_owner.status_future
        receipt = pending.result(timeout=2)
        consume = state.consume

        def settle(*args, **kwargs):
            result = consume(*args, **kwargs)
            if result.fresh_healthy:
                state.refresh_at(state.expires_at)
            return result

        with patch.object(state, "consume", settle):
            controller.runtime_turn.run()
        assert state.adopted.statuses is receipt.statuses and command.call_count == 1
        command.reset_mock()
        command.return_value = measured
        assert keys[0] in controller._Controller__updater._checkpoint_ownership.rechecks
    if not initial:
        checkpoint([("one", "other.bin"), (pair, "second.bin")])
        state.refresh_at(state.expires_at)
        controller._Controller__model_builder.request_rebuild()
        with patch.object(controller, "_get_lftp_status_snapshot", return_value=None):
            controller.runtime_turn.run()
    assert [model.published_file(k).transferred_size for k in keys] == [20, 20]
    assert all(model.published_file(k).is_stoppable for k in keys)
    lines = command.return_value.splitlines(keepends=True)
    jobs = [("one", "waiting.bin"), (pair, "next.bin")][:waiting]
    with patch.object(controller._Controller__lftp, "queue", return_value=True) as terminal:
        for p, n in jobs:
            reply = _submit(controller, Controller.Command.Action.QUEUE, ModelFile.build_file_id(n, p))
            with patch.object(controller, "_get_lftp_status_snapshot", return_value=None):
                _drive(controller, lambda: reply)
            assert reply == ["ok"]
    assert terminal.call_count == waiting
    if jobs:
        lines.insert(4, "\tCommands queued:\n" + "".join(
            f"\t{i}. pget -c {tmp_path / p / 'remote' / n} -o {tmp_path / p / 'stage'}/\n"
            for i, (p, n) in enumerate(jobs, 1)))
    command.return_value = _frame_with_count("".join(lines), 60)
    return keys, command


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("change", [
    "steady", "initial", "no_queue", "one_queue", "inode", "changed_checkpoint", "missing", "zero",
    "reset", "lower", "new_job", "epoch", "session", "expired", "late_scan", "pending", "stop", "changed_queue",
])
def test_stage_backed_writer_during_disjoint_turnover(tmp_path, pair, change):
    from dataclasses import replace

    with _downloads(tmp_path) as controller:
        waiting = {"no_queue": 0, "one_queue": 1}.get(change, 2)
        keys, command = _stage_backed_jobs(controller, tmp_path, pair, initial=change == "initial", waiting=waiting)
        state = controller._lftp_status
        owner = controller._Controller__lftp_owner
        model = controller._Controller__model
        active = controller._Controller__active_scan_process
        builder = controller._Controller__model_builder
        if change == "new_job":
            command.return_value = command.return_value.replace("[3]", "[7]")
        if change in ("reset", "lower"):
            count = 0 if change == "reset" else 10
            command.return_value = command.return_value.replace(
                "got 60 of 100 (60%)", f"got {count} of 100 ({count}%)", 1)
        state.refresh_at()
        assert controller._get_lftp_status_snapshot() is None
        reading = owner.status_future.result(timeout=2)
        assert reading.complete and reading.healthy and len(reading.statuses) == 2 + waiting
        if change in ("inode", "changed_checkpoint", "missing", "zero"):
            stage = tmp_path / "one" / "stage" / "other.bin.lftp"
            sidecar = stage.with_name(stage.name + ".lftp-pget-status")
            if change == "inode":
                replacement = stage.with_suffix(".new")
                replacement.write_bytes(stage.read_bytes())
                replacement.replace(stage)
            elif change == "missing":
                sidecar.unlink()
            else:
                amount = 0 if change == "zero" else 30
                sidecar.write_text(f"size=100\n0.pos={amount}\n")
            active.run_loop()
        elif change == "session":
            active._ScannerProcess__session_token = "new"
        elif change == "expired":
            committed = controller._Controller__updater._checkpoint_ownership._committed
            committed[keys[0]] = replace(committed[keys[0]], expiry=datetime.min)
        elif change == "epoch":
            controller.transfer_lifecycle.epochs[keys[0]] += 1
        elif change == "pending":
            controller._pending_completions.add(("other.bin", "one", None))
        elif change == "stop":
            controller._Controller__persist.stopped_file_names.add(keys[0])
        elif change == "changed_queue":
            controller._Controller__pending_queues.next_sequence(ModelFile.build_file_id("waiting.bin", "one"))
        elif change == "late_scan":
            project = builder.build_read_only_lftp_root_counter_overlays

            def late(*args, **kwargs):
                projections = project(*args, **kwargs)
                active.run_loop()
                return projections

            builder.build_read_only_lftp_root_counter_overlays = late
        stream = _stream(controller, pair)
        listener = _Subscriber(model, keys[1])
        model.add_listener(listener)
        consume = state.consume

        def settle(*args, **kwargs):
            result = consume(*args, **kwargs)
            if result.fresh_healthy:
                state.refresh_at(state.expires_at)
            return result

        accepted = change in ("steady", "initial", "no_queue", "one_queue")
        peer = change not in ("stop", "late_scan", "changed_queue", "session")
        with patch.object(state, "consume", settle), _blocked(controller) as turn:
            assert not turn.done() and state.adopted.statuses is reading.statuses
            assert state.latest is state.adopted and owner.status_future is None and command.call_count == 1
            assert model.published_file(keys[0]).transferred_size == (60 if accepted else 20)
            assert model.published_file(keys[1]).transferred_size == (60 if peer else 20)
            if peer:
                event = json.loads(next(stream).split("data: ", 1)[1])
                assert next(r for r in event["records"] if r["file_id"] == keys[1])["transferred_size"] == 60
                assert controller.get_model_root_updates(pair, [keys[1]])["records"][0]["transferred_size"] == 60
        stream.close()
        if peer:
            assert listener.records and all(value == 60 for _, value in listener.records)
        if change == "reset":
            assert model.published_file(keys[0]).transferred_size == 0


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("change", [
    "ready", "unrepaired", "expired", "missing", "replacement", "stop", "new_scan", "epoch", "session",
    "changed_queue", "handoff", "new_marker", "retired", "scan_busy",
])
def test_queue_render_recovery_intake(tmp_path, pair, change):
    from dataclasses import replace

    with _downloads(tmp_path) as controller:
        keys, command = _stage_backed_jobs(controller, tmp_path, pair, repair=True)
        owner = controller._Controller__lftp_owner
        state = owner.status
        model = controller._Controller__model
        active = controller._Controller__active_scan_process
        checks = controller._Controller__updater._checkpoint_ownership
        markers = controller._Controller__malformed_status_only_file_ids
        assert markers == {keys[0]} and checks.rechecks[keys[0]].recovered
        assert keys[0] not in checks._committed and keys[1] in checks._committed
        if change == "replacement":
            command.return_value = command.return_value.replace("[3]", "[7]")
        if change == "unrepaired":
            checks.rechecks[keys[0]].recovered = False
        stream = _stream(controller, pair)
        original = ModelBuilder.build_model
        entered = Event()
        started, resumed = [], []

        def delayed(*args, **kwargs):
            assert entered.wait(4)
            return command.return_value

        def build(current, **kwargs):
            pending = owner.status_future
            if pending is None:
                resumed.append(state.adopted)
                # The recovered writer still needs its authoritative render.
                assert model.published_file(keys[0]).transferred_size == 20
                assert model.published_file(keys[1]).transferred_size == 60
                assert keys[0] not in checks._committed
                state.refresh_at(state.expires_at)
            else:
                started.append(pending)
                entered.set()
                assert pending.result(timeout=2).healthy
                if change == "expired":
                    check = checks.rechecks[keys[0]]
                    check.owner = replace(check.owner, expiry=datetime.min)
                elif change == "missing":
                    checks.rechecks.clear()
                elif change == "new_scan":
                    active.run_loop()
                elif change == "stop":
                    controller._Controller__persist.stopped_file_names.add(keys[0])
                elif change == "epoch":
                    controller.transfer_lifecycle.epochs[keys[0]] += 1
                elif change == "session":
                    active._ScannerProcess__session_token = "new"
                elif change == "changed_queue":
                    controller._Controller__pending_queues.next_sequence(ModelFile.build_file_id("waiting.bin", "one"))
                elif change == "handoff":
                    controller._pending_completions.add(("peer", "one", None))
                elif change == "new_marker":
                    markers.add(keys[1])
                elif change == "scan_busy":
                    held, release = Event(), Event()

                    def admit():
                        with active.root_scan_admission_lock:
                            held.set()
                            assert release.wait(3)

                    with ThreadPoolExecutor(1) as pool:
                        scan = pool.submit(admit)
                        try:
                            assert held.wait(2)
                            return original(current, **kwargs)
                        finally:
                            release.set()
                            scan.result(timeout=2)
                elif change == "retired":
                    owner.discard_status()
            return original(current, **kwargs)

        command.side_effect = delayed
        state.refresh_at()
        controller._Controller__model_builder.request_rebuild()
        try:
            with patch.object(ModelBuilder, "build_model", build):
                controller.runtime_turn.run()
            pending, = started
            assert command.call_count == 1
            if change != "ready":
                assert not resumed and state.adopted is None
                assert owner.status_future is (None if change == "retired" else pending)
                assert [model.published_file(k).transferred_size for k in keys] == [20, 20]
                return
            assert resumed == [state.adopted] and state.adopted.statuses is pending.result().statuses
            assert owner.status_future is None and not markers and not checks.rechecks
            assert all(k in checks._committed and model.published_file(k).transferred_size == 60 for k in keys)
            event = json.loads(next(stream).split("data: ", 1)[1])
            assert next(row for row in event["records"] if row["file_id"] == keys[1])["transferred_size"] == 60
        finally:
            entered.set()
            stream.close()


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("change", [
    "steady", "disabled", "unverified", "overlap", "binding", "session", "superseded", "late_retirement",
    "late_scan", "stop", "shutdown", "reset", "replacement", "missing", "late_mirror_stop",
])
def test_repeated_progress_during_partial_intake(tmp_path, pair, change):
    from common import PerformanceDiagnosticsCollector
    from controller import render_progress
    from controller.peer_observation import PeerObservations

    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, "one", starting_second=True, mirror=True, mirror_pair=pair)
        controller._Controller__context.performance_diagnostics = metrics = PerformanceDiagnosticsCollector(
            lambda: change != "disabled")
        generation = metrics.duration_generation()
        controller.peer_observations = records = PeerObservations()
        owner = controller._Controller__lftp_owner
        state = owner.status
        model = controller._Controller__model
        listener = _Subscriber(model, keys[0])
        model.add_listener(listener)
        controller.placement_continuity.synchronize()
        mirror = ModelFile.build_file_id("peer", pair)
        lines = command.return_value.splitlines(keepends=True)
        frame = "".join(lines[:4] + lines[5:-3])
        command.return_value = frame
        state.refresh_at()
        assert controller._get_lftp_status_snapshot() is None
        retired = owner.status_future.result(timeout=2)
        assert retired.complete and len(retired.statuses) == 2
        consume = state.consume

        def settle(*args, **kwargs):
            result = consume(*args, **kwargs)
            if result.fresh_healthy:
                state.refresh_at(state.expires_at)
            return result

        with patch.object(state, "consume", settle):
            controller.runtime_turn.run()
        assert state.adopted.statuses is retired.statuses and command.call_count == 1
        pending = controller._pending_completions
        assert mirror in pending and pending.folders.mirror(mirror) is not None
        if change != "unverified":
            stage = tmp_path / "one" / "stage" / "second.bin"
            stage.write_bytes(b"x" * 20)
            stage.with_name("second.bin.lftp-pget-status").write_bytes(b"size=100\n0.pos=20\n")
            controller._Controller__local_scan_process.prioritize_scan("one")
            controller._Controller__local_scan_process.run_loop()
        command.return_value = _frame_with_count(frame, 40)
        listener.ready.clear()
        configured = render_progress.queue_transfer_paths

        def paths(file, roots):
            route = configured(file, roots)
            if change == "overlap" and file.file_id == mirror:
                return route[:2] + (configured(model.get_file(keys[0]), roots)[1],)
            return route

        with patch.object(render_progress, "queue_transfer_paths", paths), _blocked_across_poll(controller):
            assert listener.ready.wait(1), records.snapshot(generation)["render_admissions"]
            first = owner.status_future.result(timeout=2)
            assert model.published_file(keys[0]).transferred_size == 40
        assert command.call_count == 2 and owner.placement_turn_due
        if change == "binding":
            controller.transfer_lifecycle.epochs[mirror] = controller.transfer_lifecycle.epoch(mirror) + 1
        elif change == "session":
            controller._Controller__local_scan_process._ScannerProcess__session_token = "new"
        elif change == "superseded":
            pending.folders.discard(mirror)
        refused = change in ("unverified", "overlap", "binding", "session", "superseded")
        response = _frame_with_count(frame, 0 if change == "reset" else 60)
        if change == "replacement":
            response = response.replace("[4]", "[8]")
        if change == "missing":
            lines = response.splitlines(keepends=True)
            response = "".join(lines[:3] + lines[4:7])
        entered, release = Event(), Event()

        def delayed(*args, **kwargs):
            entered.set()
            assert release.wait(5)
            return response

        command.side_effect = delayed
        listener.ready.clear()
        stream = _stream(controller, "one")
        try:
            with _blocked(controller) as turn:
                assert state.adopted.statuses is first.statuses
                if refused:
                    assert not entered.wait(.2) and command.call_count == 2
                    assert state.latest is state.adopted
                    return
                assert entered.wait(1), records.snapshot(generation)["render_admissions"]
                reading = owner.status_future
                assert state.latest is None and not controller._completion_custody().census_current()
                if change == "late_retirement":
                    pending.folders.discard(mirror)
                elif change == "late_scan":
                    controller._Controller__active_scan_process.run_loop()
                elif change in ("stop", "late_mirror_stop"):
                    controller._Controller__persist.stopped_file_names.add(keys[0] if change == "stop" else mirror)
                elif change == "shutdown":
                    owner.begin_closing()
                release.set()
                result = reading.result(timeout=2)
                assert result.healthy and result.complete
                if change in ("steady", "disabled"):
                    assert listener.ready.wait(1)
                    end = monotonic() + 1
                    while owner.status_future is not None and monotonic() < end:
                        Event().wait(.005)
                    assert owner.status_future is None and state.latest is state.adopted
                    assert controller._completion_custody().census_current()
                    assert [model.published_file(k).transferred_size for k in keys] == [60, 60]
                    event = json.loads(next(stream).split("data: ", 1)[1])
                    assert any(r["file_id"] == keys[0] and r["transferred_size"] == 60 for r in event["records"])
                    # No chained placement deferral even if another poll becomes due.
                    Event().wait(.15)
                    assert state.next_poll_at <= datetime.now()
                    state.refresh_at(state.expires_at)
                else:
                    assert not listener.ready.wait(.12)
                    assert state.latest is None and owner.status_future is reading
                    assert model.published_file(keys[0]).transferred_size == 40
                assert command.call_count == 3 and not turn.done()
        finally:
            release.set()
            stream.close()
        if change in ("steady", "disabled"):
            assert owner.status_future is None and not owner.placement_turn_due
            assert model.published_file(keys[0]).transferred_size == 60
        elif change == "reset":
            with patch.object(state, "consume", settle):
                controller.runtime_turn.run()
            assert state.adopted.statuses is result.statuses and command.call_count == 3
            assert model.published_file(keys[0]).transferred_size == 0


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("case", [
    "ready", "waiting", "refresh", "growth", "inode", "unknown", "session", "expired", "stop", "reset",
    "disabled", "broken", "scan_busy",
])
def test_cached_preview_queue_order(tmp_path, pair, case):
    from dataclasses import replace
    from common import PerformanceDiagnosticsCollector
    from controller.peer_observation import PeerObservations
    from controller.render_progress import RenderProgress
    from web.auth_store import ApiKeyStore
    from web.handler.performance_diagnostics import PerformanceDiagnosticsHandler
    from web.web_app import WebApp
    from webtest import TestApp

    with _downloads(tmp_path) as controller:
        keys, command = _stage_backed_jobs(controller, tmp_path, pair, waiting=1)
        owner = controller._Controller__lftp_owner
        engine = controller._Controller__lftp
        state = owner.status
        model = controller._Controller__model
        active = controller._Controller__active_scan_process
        checks = controller._Controller__updater._checkpoint_ownership

        frame = command.return_value

        def count(n):
            return frame.replace("got 60 of 100 (60%)", f"got {n} of 100 ({n}%)")

        command.return_value = count(30)
        state.refresh_at()
        assert controller._get_lftp_status_snapshot() is None
        prior = owner.status_future.result(timeout=2)
        consume = state.consume

        def settle(*args, **kwargs):
            result = consume(*args, **kwargs)
            if result.fresh_healthy:
                state.refresh_at(state.expires_at)
            return result

        with patch.object(state, "consume", settle):
            controller.runtime_turn.run()
        assert state.adopted.statuses is prior.statuses and command.call_count == 1
        assert [model.get_file(k).transferred_size for k in keys] == [30, 30]
        controller._Controller__context.performance_diagnostics = metrics = PerformanceDiagnosticsCollector(
            lambda: case != "disabled")
        metrics.duration_generation()
        context = controller._Controller__context
        context.args.html_path = str(tmp_path)
        auth = ApiKeyStore()
        token = auth.create_api_key("test", ["admin"])["secret"]
        app = WebApp(context, controller, auth_store=auth)
        PerformanceDiagnosticsHandler(context, controller).add_routes(app)
        client = TestApp(app, extra_environ={"HTTP_AUTHORIZATION": "Bearer " + token})
        controller.peer_observations = records = PeerObservations()
        if case == "broken":
            records.append_admission = Mock(side_effect=RuntimeError("observation failed"))
        prior_epoch = state.adopted.epoch
        accepted = str(state.adopted.accepted_ns)
        command.reset_mock()
        sent, release = Event(), Event()
        gates = [Event(), Event()]
        target = ModelFile.build_file_id("next.bin", pair)

        def delayed(*args, **kwargs):
            if sent.is_set():
                assert release.wait(5)
                lines = count(0 if case == "reset" else 70).splitlines(keepends=True)
                lines.insert(6, f"\t2. pget -c {tmp_path / pair / 'remote' / 'next.bin'} "
                                f"-o {tmp_path / pair / 'stage'}/\n")
                return "".join(lines)
            index = command.call_count - 1
            assert gates[index].wait(4)
            return count((40, 50)[index])

        command.side_effect = delayed
        listeners = [_Subscriber(model, k) for k in keys]
        for listener in listeners:
            model.add_listener(listener)
        ready = controller.scans.ready
        covered = controller.scans.remote_covered

        held, unlock = Event(), Event()
        workers = []
        match = model.matching_active_progress_overlays

        def hold_scan():
            with active.root_scan_admission_lock:
                held.set()
                assert unlock.wait(3)

        def matching(*args, **kwargs):
            if held.is_set():
                unlock.set()
            return match(*args, **kwargs)

        def available(peer):
            if case == "scan_busy" and peer.file_id in keys and not workers:
                workers.append(pool.submit(hold_scan))
                assert held.wait(1)
            return False if case != "ready" and peer.file_id in keys else ready(peer)

        def remote(peer):
            return False if case == "unknown" and peer.file_id == keys[0] else covered(peer)

        # Pause after publication so even a delayed scanner cannot race a
        # third scripted read. The real scheduler still issues the second.
        observe = RenderProgress.observe
        ingress, previews = Event(), []

        def observed(lane, poll):
            result = observe(lane, poll)
            previews.append(poll.future)
            if len(previews) == 2:
                assert ingress.wait(4)
            return result

        stream = _stream(controller, "one")
        with ThreadPoolExecutor(1) as pool, patch.object(model, "matching_active_progress_overlays", matching), \
                patch.object(engine, "queue", side_effect=lambda *a, **k: sent.set() or True) as terminal, \
                patch.object(controller.scans, "ready", available), patch.object(controller.scans, "remote_covered", remote):
            try:
                with patch.object(RenderProgress, "observe", observed), _blocked(controller):
                    for gate, amount in zip(gates, (40, 50)):
                        for listener in listeners:
                            listener.ready.clear()
                        gate.set()
                        assert all(listener.ready.wait(1) for listener in listeners)
                        assert [model.published_file(k).transferred_size for k in keys] == [amount, amount]
                        event = json.loads(next(stream).split("data: ", 1)[1])
                        assert next(r for r in event["records"] if r["file_id"] == keys[0])["transferred_size"] == amount
                    if case in ("inode", "growth"):
                        stage = tmp_path / "one" / "stage" / "other.bin.lftp"
                        if case == "inode":
                            other = stage.with_suffix(".new")
                            other.write_bytes(stage.read_bytes())
                            other.replace(stage)
                        stage.with_name(stage.name + ".lftp-pget-status").write_text("size=100\n0.pos=56\n")
                    if case not in ("waiting", "scan_busy"):
                        active.run_loop()
                        assert active.generation > checks._generation
                    if case == "session":
                        active._ScannerProcess__session_token = "new"
                    elif case == "expired":
                        checks._committed[keys[0]] = replace(checks._committed[keys[0]], expiry=datetime.min)
                    elif case == "stop":
                        controller._Controller__persist.stopped_file_names.add(keys[0])
                    answer = _submit(controller, Controller.Command.Action.QUEUE, target)
                    ingress.set()
                    assert sent.wait(1)
                    assert command.call_count == len(previews) == 2 and previews[0] is not previews[1]
                terminal.assert_called_once()
                _drive(controller, lambda: answer and owner.status_future is not None)
                assert answer == ["ok"]
                pending = owner.status_future
                assert not pending.done() and state.adopted is None
                expected = [30 if case in ("unknown", "expired", "stop", "inode", "session") else 50,
                            30 if case == "session" else 50]
                assert [model.published_file(k).transferred_size for k in keys] == expected
                for listener, amount in zip(listeners, expected):
                    values = [value for _, value in listener.records]
                    assert values[:2] == [40, 50]
                    if amount == 50:
                        assert all(value == 50 for value in values[1:])
            finally:
                ingress.set()
                unlock.set()
                for gate in gates:
                    gate.set()
                release.set()
                stream.close()
        if case == "scan_busy":
            worker, = workers
            worker.result(timeout=1)
        data = client.get("/server/admin/performance-diagnostics/v1").json
        if case == "disabled":
            assert "peer_placement" not in data
        elif case == "broken":
            assert records.append_admission.called
        else:
            report, = [e for e in data["peer_placement"]["render_admissions"] if e["phase"] == "queue"]
            assert report["reason"] == "retain_peers" and report["epoch"] == prior_epoch
            assert report["owner_accepted_ns"] == accepted
            assert report["eligible"] == {"unknown": 1, "stop": 1, "expired": 1, "session": 0}.get(case, 2)
            assert report["evidence"] == {"custody_veto": 0}
            if case == "unknown":
                assert report["skipped"] == {"remote_unknown": 1}
            assert ".bin" not in json.dumps(report)
        if case in ("refresh", "reset", "growth", "waiting"):
            receipt = pending.result(timeout=2)
            assert receipt.healthy and receipt.complete and len(receipt.statuses) == 4
            with patch.object(state, "consume", settle):
                controller.runtime_turn.run()
            assert state.adopted.statuses is receipt.statuses and command.call_count == 3
            assert [model.published_file(k).transferred_size for k in keys] == [0 if case == "reset" else 70] * 2


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("case", [
    "handoff", "early", "no_mirror", "disabled", "unacknowledged", "sequence", "missing", "replacement",
    "reset", "expired", "session", "stopped", "stopped_peer", "overlap", "withdrawn", "failed", "incomplete",
    "new_scan", "zero_stage", "ahead_stage", "skipped_scan", "shutdown",
])
def test_retired_mirror_queue_progress(tmp_path, pair, case):
    from common import Constants, PerformanceDiagnosticsCollector
    from controller import render_progress
    from controller.queue_resets import JournalReset, QueueResets
    from controller.peer_observation import PeerObservations

    with _downloads(tmp_path) as controller:
        retire = case != "no_mirror"
        early = case == "early"
        scanner = controller._Controller__active_scanner
        controller._Controller__context.config.lftp.use_temp_file = True
        scanner._MultiPathActiveScanner__use_temp_file = True
        for inner in scanner._MultiPathActiveScanner__scanners.values():
            inner.set_lftp_temp_suffix(Constants.LFTP_TEMP_FILE_SUFFIX)

        def checkpoint(rows):
            scanner.set_active_files([(n, p, p) for p, n in rows])
            path = tmp_path / "one" / "stage" / "other.bin.lftp"
            path.write_bytes(b"x" * 75)
            amount = {"zero_stage": 0, "ahead_stage": 34}.get(case, 20)
            path.with_name(path.name + ".lftp-pget-status").write_text(f"size=100\n0.pos={amount}\n")
            controller._Controller__active_scan_process.run_loop()

        keys, command = _seed(controller, tmp_path, pair, single=True, counterless=True, mirror=retire,
                              temporary=not early, initial=checkpoint if early else None)
        key, = keys
        controller._Controller__context.performance_diagnostics = metrics = PerformanceDiagnosticsCollector(
            lambda: case != "disabled")
        generation = metrics.duration_generation()
        controller.peer_observations = records = PeerObservations()
        owner = controller._Controller__lftp_owner
        engine = controller._Controller__lftp
        state = owner.status
        model = controller._Controller__model
        builder = controller._Controller__model_builder
        controller.placement_continuity.synchronize()
        mirror = ModelFile.build_file_id("peer", "one")
        lines = command.return_value.splitlines(keepends=True)
        command.return_value = _frame_with_count("".join(lines), 30)
        state.refresh_at()
        assert controller._get_lftp_status_snapshot() is None
        retired = owner.status_future.result(timeout=2)
        assert retired.complete and len(retired.statuses) == 1
        consume = state.consume

        def settle(*args, **kwargs):
            result = consume(*args, **kwargs)
            if result.fresh_healthy:
                state.refresh_at(state.expires_at)
            return result

        with patch.object(state, "consume", settle), _blocked(controller):
            if not early:
                checkpoint([("one", "other.bin")])
                if case == "skipped_scan":
                    checkpoint([("one", "other.bin")])
        assert state.adopted.statuses is retired.statuses and command.call_count == 1
        pending = controller._pending_completions
        assert (pending.folders.mirror(mirror) is not None) is retire
        if not early:
            builder.request_rebuild()
            with patch.object(controller, "_get_lftp_status_snapshot", return_value=None):
                controller.runtime_turn.run()
        assert model.published_file(key).transferred_size == 30
        target = ModelFile.build_file_id("next.bin", pair)
        resets = controller._queue_resets = QueueResets(controller.wake_process)
        entered, release, issued, deliver = Event(), Event(), Event(), Event()

        def hold(check, current):
            entered.set()
            assert release.wait(6)
            if case == "failed":
                raise OSError("reset failed")

        def delayed(*args, **kwargs):
            issued.set()
            assert deliver.wait(5)
            return response

        configured = render_progress.queue_transfer_paths

        def paths(file, roots):
            route = configured(file, roots)
            if case == "overlap" and file.file_id == target:
                return route[:2] + (configured(model.get_file(key), roots)[1],)
            return route

        stream = _stream(controller, "one")
        try:
            with patch.object(JournalReset, "run", hold), patch.object(engine, "queue", return_value=True) as terminal:
                answer = _submit(controller, Controller.Command.Action.QUEUE, target)
                with patch.object(controller, "_get_lftp_status_snapshot", return_value=None):
                    _drive(controller, lambda: entered.is_set())
                assert not answer
                terminal.assert_called_once()
            queued = controller._Controller__pending_queues
            attempt = queued[target]
            assert attempt.acknowledged and attempt.awaiting_journal
            assert not queued.owns_file_check(target, attempt.operation_sequence)
            before = model.published_file(target)
            other = [line.replace("[3]", "[4]").replace("other.bin", "next.bin").replace("/one/", f"/{pair}/")
                     for line in lines[2:]]
            if case != "missing":
                lines.extend(other[1:])
                lines.insert(3, other[0].replace("Now executing: ", "-"))
            response = _frame_with_count("".join(lines), 0 if case == "reset" else 60)
            if case == "replacement":
                response = response.replace("[3]", "[7]")
            elif case == "incomplete":
                response = response.replace("@host", "@other", 1)
            command.side_effect = delayed
            listener = _Subscriber(model, key)
            model.add_listener(listener)
            advancing = case in ("handoff", "early", "no_mirror", "disabled")
            with patch.object(render_progress, "queue_transfer_paths", paths), _blocked(controller) as turn:
                assert issued.wait(1)
                poll = owner.status_future
                if case == "unacknowledged":
                    attempt.acknowledged = False
                elif case == "sequence":
                    queued.next_sequence(target)
                elif case == "expired":
                    state.expires_at = datetime.min
                elif case == "session":
                    controller._Controller__active_scan_process._ScannerProcess__session_token = "new"
                elif case in ("stopped", "stopped_peer"):
                    controller._Controller__persist.stopped_file_names.add(target if case == "stopped" else key)
                elif case == "withdrawn":
                    attempt.awaiting_journal = False
                elif case == "new_scan":
                    controller._Controller__active_scan_process.run_loop()
                elif case == "failed":
                    release.set()
                    assert isinstance(resets.pending[target].future.exception(timeout=2), OSError)
                elif case == "shutdown":
                    owner.begin_closing()
                deliver.set()
                reading = poll.result(timeout=2)
                assert reading.complete is (case != "incomplete")
                assert listener.ready.wait(1 if advancing else .1) is advancing, records.snapshot(generation)
                assert not turn.done() and not answer and command.call_count == 2
                assert owner.status_future is poll and state.adopted is None and state.latest is None
                assert not controller._completion_custody().census_current()
                assert model.published_file(key).transferred_size == (60 if advancing else 30)
                if advancing:
                    assert not queued.owns_file_check(target, attempt.operation_sequence)
                    assert model.published_file(target) == before
                    event = json.loads(next(stream).split("data: ", 1)[1])
                    assert any(r["file_id"] == key and r["transferred_size"] == 60 for r in event["records"])
            if advancing or case == "reset":
                assert owner.status_future is poll
                with patch.object(state, "consume", settle), _blocked(controller):
                    assert state.adopted.statuses is reading.statuses and command.call_count == 2
                    assert not answer and not queued.owns_file_check(target, attempt.operation_sequence)
                assert model.published_file(key).transferred_size == (0 if case == "reset" else 60)
                assert listener.records
                if advancing:
                    assert all(n == 60 for _, n in listener.records)
        finally:
            deliver.set()
            release.set()
            resets.close()
            stream.close()
        if advancing:
            assert answer == ["ok"]
