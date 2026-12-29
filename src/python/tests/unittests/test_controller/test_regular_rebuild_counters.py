"""An advancing PGET can refresh a scoped snapshot while a full render remains due."""

from dataclasses import replace
from datetime import datetime, timedelta
from unittest.mock import patch

import pytest

from common.breadcrumb_trace import BreadcrumbTraceCollector
from model import ModelFile, VersionOnlyModelListener
from tests.unittests.test_controller.test_independent_download_updates import Controller, _downloads, _drive, _submit
from tests.unittests.test_controller.test_rated_peer_storage import _poll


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
