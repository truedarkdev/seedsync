"""An advancing PGET can refresh a scoped snapshot while a full render remains due."""

from dataclasses import replace
from datetime import datetime, timedelta
import json
from unittest.mock import patch
from wsgiref.util import setup_testing_defaults

import bottle
import pytest

from common import Constants
from common.breadcrumb_trace import BreadcrumbTraceCollector
from model import ModelFile, VersionOnlyModelListener
from tests.unittests.test_controller.test_independent_download_updates import Controller, _downloads, _drive, _submit
from tests.unittests.test_controller.test_rated_peer_storage import _poll
from web.handler.model_api import ModelApiHandler


def _frame(owner, root, pair):
    custody, _ = _poll(owner, root, "one", "20.00")
    engine = custody.backend
    owner._Controller__lftp = engine
    command = engine._Lftp__run_command
    lines = command.return_value.splitlines(keepends=True)
    other = [line.replace("[3]", "[4]").replace("other.bin", "second.bin").replace("/one/", f"/{pair}/")
             for line in lines[2:]]
    lines.extend(other[1:])
    lines.insert(3, other[0].replace("Now executing: ", "-"))
    command.return_value = "".join(lines)
    return engine, command


class _Changes(VersionOnlyModelListener):
    def __init__(self, model):
        self.model = model
        self.rows = []

    def model_version_changed(self, version, pair, key):
        file = self.model.published_file(key)
        if file is not None:
            self.rows.append((key, file.transferred_size))


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("case", [
    "advancing", "observed", "broken", "pending", "no_checkpoint", "stop", "changed_job",
    "replaced", "expired", "different_epoch", "incomplete", "regression", "extra_credit", "terminal",
])
def test_regular_progress_before_required_build(tmp_path, pair, case):
    with _downloads(tmp_path) as controller:
        rows = [("one", "other.bin"), (pair, "second.bin")]
        keys = [ModelFile.build_file_id(name, p) for p, name in rows]
        model = controller._Controller__model
        builder = controller._Controller__model_builder
        scanner = controller._Controller__remote_scan_process
        for p, name in rows:
            (tmp_path / p / "remote" / name).write_bytes(b"x" * 100)
        scanner.run_loop()
        _drive(controller, lambda: all(model.has_root_file(key) for key in keys))
        for key in keys:
            reply = _submit(controller, Controller.Command.Action.QUEUE, key)
            _drive(controller, lambda: reply)
            assert reply == ["ok"]
        for p, name in rows:
            stage = tmp_path / p / "stage" / name
            stage.write_bytes(b"x" * 20)
            if name != "other.bin" or case != "no_checkpoint":
                stage.with_name(name + ".lftp-pget-status").write_bytes(b"size=100\n0.pos=20\n")
        controller._Controller__local_scan_process.run_loop()
        backend, command = _frame(controller, tmp_path, pair)
        state = controller._lftp_status

        def visible():
            return [controller.get_model_root_updates(p, [key])["records"][0]["transferred_size"]
                    for (p, _), key in zip(rows, keys)]

        def poll():
            result = backend.poll_transfers()
            assert result.healthy and result.complete and [item.file_id for item in result.statuses] == keys
            if case == "incomplete" and result.statuses[1].total_transfer_state.size_local == 40:
                result = result._replace(complete=False)
            state.accept_native(result, controller._Controller__progress_publication_epoch, "poll")
            return result.statuses, True

        controller._get_lftp_status_snapshot = poll
        state.refresh_at()
        builder.request_rebuild()
        controller.runtime_turn.run()
        assert visible() == [20, 20]
        assert model.get_file(keys[0]).is_stoppable is (case != "no_checkpoint")
        assert not controller._Controller__pending_queues
        side = tmp_path / "one" / "remote" / "added.bin"
        side.write_bytes(b"added")
        if case == "replaced":
            (side.parent / "other.bin").write_bytes(b"y" * 110)
        scanner.run_loop()
        original = builder.build_model
        before = []
        changes = _Changes(model)
        model.add_listener(changes)
        pending = controller._pending_completions
        pending.add(("peer", "one", None))
        witness = controller._Controller__updater._checkpoint_ownership._committed
        assert keys[0] in witness
        if case == "expired":
            witness[keys[0]] = replace(witness[keys[0]], expiry=datetime.now() - timedelta(seconds=1))
        elif case == "different_epoch":
            witness[keys[0]] = replace(witness[keys[0]], lifecycle_epoch=999)
        elif case == "stop":
            controller._Controller__persist.stopped_file_names.add(keys[0])
        elif case == "extra_credit":
            project = builder.build_read_only_lftp_root_counter_overlays

            def altered(*args, **kwargs):
                overlays = project(*args, **kwargs)
                if overlays and keys[0] in overlays:
                    overlays[keys[0]] = replace(overlays[keys[0]], transferred_size=77)
                return overlays

            builder.build_read_only_lftp_root_counter_overlays = altered
        elif case == "pending":
            pending.add(("other.bin", "one", None))

        frame = command.return_value.replace("got 20 of 100 (20%)", "got 40 of 100 (40%)")
        if case == "changed_job":
            frame = frame.replace("[3]", "[5]")
        if case in ("regression", "terminal"):
            amount = 12 if case == "regression" else 100
            frame = frame.replace("got 40 of 100 (40%)", f"got {amount} of 100 ({amount}%)", 1)
        command.return_value = frame

        def render(**kwargs):
            before.append((visible(), list(changes.rows)))
            return original(**kwargs)

        collector = BreadcrumbTraceCollector(lambda: case in ("observed", "broken"), max_entries=64)
        emitter = collector.create_emitter()
        builder.set_stop_resume_trace_breadcrumb(emitter)
        try:
            with patch.object(builder, "build_model", render), patch.object(
                    emitter, "is_effectively_enabled", wraps=emitter.is_effectively_enabled) as policy:
                if case == "broken":
                    policy.side_effect = RuntimeError("diagnostics offline")
                builder.request_rebuild()
                state.refresh_at()
                controller.runtime_turn.run()
                assert policy.called
        finally:
            collector.close(timeout=2)
            model.remove_listener(changes)

        (counts, notices), = before
        expected = [40, 40] if case in ("advancing", "observed", "broken") else [20, 40]
        if case in ("stop", "incomplete"):
            expected = [20, 20]
        assert counts == expected
        assert all((key, 40) in notices for key, amount in zip(keys, expected) if amount == 40)
        assert model.has_root_file(ModelFile.build_file_id(side.name, "one"))
        if case in ("advancing", "observed", "broken"):
            assert visible() == [40, 40]
            assert all(value == 40 for key, value in changes.rows if key in keys)


@pytest.mark.parametrize("case", [
    "same", "other_pair", "no_witness", "initial_zero", "changed_job", "expired", "changed_scan",
    "late_stop", "missing", "replacement", "failed_peer", "reset", "no_rate", "new_owner",
    "pending", "wrong_action", "failed_projection", "retry", "retry_new_job", "retry_advance",
    "new_session", "new_receipt", "retry_zero", "retry_zero_new_job", "retry_missing",
    "retry_missing_no_rate", "retry_missing_new_job", "retry_missing_listener", "late_expiry", "retain_error",
])
def test_first_measured_regular_step_precedes_disjoint_build(tmp_path, case):
    pair = "two" if case == "other_pair" else "one"
    with _downloads(tmp_path) as controller:
        model = controller._Controller__model
        builder = controller._Controller__model_builder
        active = controller._Controller__active_scanner
        active._MultiPathActiveScanner__use_temp_file = True
        for scanner in active._MultiPathActiveScanner__scanners.values():
            scanner.set_lftp_temp_suffix(Constants.LFTP_TEMP_FILE_SUFFIX)
        controller._Controller__context.config.lftp.use_temp_file = True
        rows = [("one", "other.bin"), (pair, "second.bin")]
        first, key = [ModelFile.build_file_id(n, p) for p, n in rows]
        for p, name in rows:
            (tmp_path / p / "remote" / name).write_bytes(b"x" * 10000)
        controller._Controller__remote_scan_process.run_loop()
        _drive(controller, lambda: model.has_root_file(first) and model.has_root_file(key))
        for target in (first, key):
            reply = _submit(controller, Controller.Command.Action.QUEUE, target)
            _drive(controller, lambda: reply)
            assert reply == ["ok"]
        backend, command = _frame(controller, tmp_path, pair)
        state = controller._lftp_status
        frame = command.return_value
        prior = 0 if case == "initial_zero" else 49
        requests = []
        retry = case.startswith("retry")

        def fresh(peer, progress):
            data = frame
            for count in (peer, progress):
                if count is None:
                    # Preserve the running job but omit its last, measured line.
                    data = data.rsplit("\n", 2)[0] + "\n"
                    continue
                data = data.replace("got 20 of 100 (20%)", f"got {count} of 10000 ({count // 100}%)", 1)
            changed = (case == "changed_job" and progress == 430) or (case.endswith("_new_job") and len(requests) >= 2)
            if changed:
                data = data.replace("[4]", "[7]")
            if case.endswith("no_rate"):
                data = data.replace(" 1.0M/s eta:2s", "")
            command.return_value = data

            def poll():
                result = backend.poll_transfers()
                assert result.healthy and result.complete and [x.file_id for x in result.statuses] == [first, key]
                assert [x.total_transfer_state.size_local for x in result.statuses] == [peer, progress]
                assert result.statuses[1].id == (7 if changed else 4)
                requests.append(progress)
                state.accept_native(result, controller._Controller__progress_publication_epoch, None)
                return result.statuses, True

            controller._get_lftp_status_snapshot = poll
            state.refresh_at()

        for p, name in rows:
            path = tmp_path / p / "stage" / (name + Constants.LFTP_TEMP_FILE_SUFFIX)
            path.write_bytes(b"x" * (8300 if name == "other.bin" else 49))
            if name == "other.bin":
                path.with_name(path.name + ".lftp-pget-status").write_bytes(b"size=10000\n0.pos=8100\n")
        active.set_active_files([(n, p, p) for p, n in rows])
        process = controller._Controller__active_scan_process
        process._ScannerProcess__run_inline_scan()
        fresh(8300, prior)
        builder.request_rebuild()
        controller.runtime_turn.run()
        shown = model.published_file(key)
        assert shown and shown.local_size == 0 and not shown.is_stoppable and shown.download_progress == 0
        assert shown.transferred_size == prior and not controller._Controller__pending_queues
        assert model.published_file_job_identity(key) is None
        controller._pending_completions.add(("peer", "one", None))
        if case == "no_witness":
            builder._ModelBuilder__active_files[key].active_stat_witness = None
        elif case == "expired":
            committed = controller._Controller__updater._checkpoint_ownership._committed
            committed[key] = replace(committed[key], expiry=datetime.min)
        elif case == "missing":
            path.unlink()
            process._ScannerProcess__run_inline_scan()
        elif case == "replacement":
            (tmp_path / pair / "remote" / "second.bin").write_bytes(b"x" * 11000)
            controller._Controller__remote_scan_process.run_loop()
        elif case == "reset":
            path.with_name(path.name + ".lftp-pget-status").write_text("size=10000\n0.pos=0\n")
            process._ScannerProcess__run_inline_scan()
        elif case == "pending":
            controller._pending_completions.add(("second.bin", pair, None))
        elif case == "retain_error":
            def unavailable(row):
                raise RuntimeError("retention unavailable")
            builder.retain_initial_pget_measurement = unavailable

        def stream():
            env = {}
            setup_testing_defaults(env)
            bottle.request.bind(env)
            bottle.response.bind()
            reader = ModelApiHandler(controller)._ModelApiHandler__handle_stream(pair)
            assert "event: model-page" in next(reader)
            return reader

        def read(reader):
            message = json.loads(next(reader).split("data: ", 1)[1])
            return message["model_version"], {x["file_id"]: x for x in message["records"]}

        class Listener(_Changes):
            def model_version_changed(self, version, pair, changed):
                super().model_version_changed(version, pair, changed)
                if case == "retry_missing_listener" and changed == key and len(requests) == 2:
                    raise RuntimeError("unavailable subscriber")

        listener = Listener(model)
        model.add_listener(listener)
        fast, slow = stream(), stream()
        original = builder.build_model
        advance = model.publish_active_lftp_root_counters
        early = []
        expected = case in ("same", "other_pair", "no_rate") or retry
        project = builder.build_active_transfer_roots

        def partial(keys, *args, **kwargs):
            if keys == {key} and case == "failed_projection":
                raise RuntimeError("projection unavailable")
            result = project(keys, *args, **kwargs)
            if keys == {key} and case == "wrong_action":
                result.model.get_file(key).is_stoppable = True
            return result

        def peer_handoff(*args, **kwargs):
            if case == "failed_peer":
                return set(), "snapshot"
            result = advance(*args, **kwargs)
            if case == "late_stop":
                controller._Controller__persist.stopped_file_names.add(key)
            if case == "changed_scan":
                process._ScannerProcess__run_inline_scan()
            elif case == "new_session":
                process._ScannerProcess__session_token = "new"
            elif case == "new_owner":
                controller.transfer_lifecycle.advance(key)
            elif case == "new_receipt":
                state.accept_native(backend.poll_transfers(), controller._Controller__progress_publication_epoch, None)
            elif case == "late_expiry":
                state.expires_at = datetime.min
            return result

        def held_render(**kwargs):
            current = model.published_file(key)
            assert current.transferred_size == (430 if expected else prior)
            assert model.active_progress_overlay(key) is None and model.published_file_job_identity(key) is None
            assert not current.is_stoppable and not current.resume_checkpoint_present
            recent = builder._ModelBuilder__recent_live_transfer_snapshots.get(key)
            assert key not in builder._ModelBuilder__pget_display.floors
            if expected:
                assert recent.size_local == prior and recent.measurement is builder.get_lftp_status(key).total_transfer_state
                assert model.published_file(first).transferred_size == 9200
                assert model.get_file(key).transferred_size == prior
                early.append(read(fast))
                if retry:
                    raise RuntimeError("full build unavailable")
            else:
                assert recent is None or recent.measurement is None or recent.measurement.size_local != 430
                early.append(None)
            return original(**kwargs)

        try:
            fresh(9200, 430)
            builder.request_rebuild()
            with patch.object(builder, "build_model", held_render), patch.object(
                    model, "publish_active_lftp_root_counters", peer_handoff), patch.object(
                    builder, "build_active_transfer_roots", partial):
                if retry:
                    with pytest.raises(RuntimeError, match="full build unavailable"):
                        controller.runtime_turn.run()
                else:
                    controller.runtime_turn.run()
            assert requests == [prior, 430] and len(early) == 1
            if retry:
                version, before = early[0]
                assert before[key]["transferred_size"] == model.published_file(key).transferred_size == 430
                assert [v for k, v in listener.rows if k == key] == [430]
                if case.startswith("retry_missing"):
                    raw = None
                    latest = None if case.endswith("_new_job") else 430
                elif case.startswith("retry_zero"):
                    raw = latest = 0
                else:
                    raw = latest = 550 if case == "retry_advance" else prior
                fresh(9400, raw)
                controller.runtime_turn.run()
                assert requests == [prior, 430, raw]
                assert model.published_file(key).transferred_size == model.get_file(key).transferred_size == latest
                assert [v for k, v in listener.rows if k == key] == [430, latest]
                for reader in fast, slow:
                    later, after = read(reader)
                    assert later > version and after[key]["transferred_size"] == latest
                    assert not after[key]["view"]["actions"]
                if raw is None and latest == 430:
                    for peer, measurement in ((9500, None), (9600, 430), (9700, 0)):
                        fresh(peer, measurement)
                        builder.request_rebuild()
                        controller.runtime_turn.run()
                        count = 0 if measurement == 0 else 430
                        assert model.get_file(key).transferred_size == model.published_file(key).transferred_size == count
                    assert requests == [prior, 430, None, None, 430, 0]
                    assert [v for k, v in listener.rows if k == key and v != 430] == [0]
                    for reader in fast, slow:
                        later, after = read(reader)
                        assert after[key]["transferred_size"] == 0 and not after[key]["view"]["actions"]
            elif expected:
                version, before = early[0]
                later, after = read(slow)
                assert later >= version and before[key] == after[key]
                assert before[key]["transferred_size"] == 430 and not before[key]["view"]["actions"]
                assert model.get_file(key).transferred_size == 430
            elif case in ("wrong_action", "failed_projection", "failed_peer", "retain_error"):
                assert model.published_file(key).transferred_size == model.get_file(key).transferred_size == 430
                assert [v for k, v in listener.rows if k == key] == [430]
        finally:
            model.remove_listener(listener)
            fast.close()
            slow.close()
