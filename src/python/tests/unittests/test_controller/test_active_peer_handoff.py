"""A pending disjoint root need not render twice for one due native poll."""

from dataclasses import replace
from datetime import datetime, timedelta
import os
from threading import Event
from time import monotonic
from unittest.mock import patch

import pytest

from common.performance_diagnostics import PerformanceDiagnosticsCollector
from controller.queue_dispatch_registry import PendingQueueDispatch
from model import ModelFile
from tests.unittests.test_controller.test_independent_download_updates import _downloads
from tests.unittests.test_controller.test_rated_peer_storage import _poll
from tests.unittests.test_controller.test_startup_poll_handoff import _hold_startup


def _active(owner, root, pair, *, mixed=True, scan=True):
    for name in ("other.bin", "next.bin"):
        (root / pair / "remote" / name).write_bytes(b"x" * 100)
    for part in ("remote", "final"):
        target = root / "one" / part / "pending"
        target.mkdir()
        (target / "leaf").write_bytes(b"data")
    os.utime(target / "leaf", (1_700_000_000,) * 2)
    owner._Controller__local_scan_process.run_loop()
    owner._Controller__remote_scan_process.run_loop()
    custody, _ = _poll(owner, root, pair, "20.00")
    engine = owner._Controller__lftp = custody.backend
    native = engine._Lftp__run_command
    lines = native.return_value.splitlines(keepends=True)
    source, stage = root / pair / "remote" / "next.bin", root / pair / "stage"
    if mixed:
        mirror = f"[4] mirror -c {root / 'one' / 'remote' / 'peer'} {root / 'one' / 'stage'}/"
        lines.insert(3, f"\t-{mirror} -- 40/100 (40%)\n")
        lines.insert(4, f"\tCommands queued:\n\t1. pget -c {source} -o {stage}/\n")
        lines.append(f" {mirror}  -- 40/100 (40%)\n")
        lines.append("\\transfer `payload.bin'\n`payload.bin', got 40 of 100 (40%)\n")
    else:
        second = [line.replace("[3]", "[4]").replace("other.bin", "next.bin") for line in lines[2:]]
        lines.extend(second[1:])
        lines.insert(3, second[0].replace("Now executing: ", "-"))
    native.return_value = "".join(lines)
    result = engine.poll_transfers()
    assert result.complete and result.healthy and len(result.statuses) == (3 if mixed else 2)
    dispatches = owner._Controller__pending_queues
    if mixed:
        queued = result.statuses[0]
        dispatch = PendingQueueDispatch(monotonic(), queued.name, pair, submission_started=True,
                                        acknowledged=True, operation_sequence=dispatches.next_sequence(queued.file_id))
        assert dispatches.reserve(queued.file_id, dispatch)
    state = owner._lftp_status

    def initial():
        state.accept_native(result, owner._Controller__progress_publication_epoch, "initial")
        return result.statuses, True

    state.refresh_at()
    with patch.object(owner, "_get_lftp_status_snapshot", initial):
        owner.runtime_turn.run()
    assert state.latest is state.adopted and state.latest is not None and not dispatches
    assert len(owner._Controller__active_downloading_file_names) == 2
    native.return_value = native.return_value.replace("got 20 of 100 (20%)", "got 35 of 100 (35%)")
    owner._pending_completions.add(("pending", "one", None))
    if scan:
        (root / "one" / "final" / "observed").write_bytes(b"local")
        owner._Controller__local_scan_process.run_loop()
    else:
        owner._Controller__model_builder.request_rebuild()
    state.next_poll_at = datetime.now()
    native.reset_mock()
    return native


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("mixed", [False, True])
@pytest.mark.parametrize("scan", [False, True])
def test_one_fresh_build_for_due_peers_and_a_pending_folder(tmp_path, pair, mixed, scan):
    with _downloads(tmp_path) as controller:
        diagnostics = PerformanceDiagnosticsCollector(lambda: True)
        controller._Controller__context.performance_diagnostics = diagnostics
        native = _active(controller, tmp_path, pair, mixed=mixed, scan=scan)
        owner = controller._Controller__lftp_owner
        state = owner.status
        builder = controller._Controller__model_builder
        first = state.adopted
        with patch.object(builder, "build_model", wraps=builder.build_model) as render:
            controller.runtime_turn.run()
            render.assert_not_called()
            assert state.latest is None and state.adopted is first
            future = owner.status_future
            assert future is not None
            future.result(timeout=3)
            consume = state.consume

            def settle(*args, **kwargs):
                intake = consume(*args, **kwargs)
                assert intake.fresh_healthy
                # This scripted result belongs to one poll even on a slow host.
                state.next_poll_at = datetime.now() + timedelta(seconds=5)
                return intake

            with patch.object(state, "consume", settle):
                controller.runtime_turn.run()
            render.assert_called_once()
            native.assert_called_once()
        assert state.latest is state.adopted and state.latest is not first
        assert owner.status_future is None
        pending = ModelFile.build_file_id("pending", "one")
        assert pending in controller._pending_completions
        key = ModelFile.build_file_id("other.bin", pair)
        assert controller.get_model_root_updates(pair, [key])["records"][0]["transferred_size"] == 35
        if scan:
            # Only the committed Local pass can establish the new authority.
            # Keep its follow-up check even though fresh progress is visible.
            assert builder.get_local_source_root(ModelFile.build_file_id("observed", "one")) is not None
            assert not controller._pending_completions.authority_rebuilt(pending)
            assert diagnostics.snapshot()["counters"]["model_rebuild_completion_gate"] == 0
            controller.runtime_turn.run()
            native.assert_called_once()
        assert diagnostics.snapshot()["counters"]["model_rebuild_completion_gate"] == 1
        assert controller._pending_completions.awaiting_source(pending)


@pytest.mark.parametrize("case", ["held", "failed", "retired"])
def test_handoff_cannot_skip_next_explicit_build(tmp_path, case):
    with _downloads(tmp_path) as controller:
        _active(controller, tmp_path, "one")
        owner = controller._Controller__lftp_owner
        state, builder = owner.status, controller._Controller__model_builder
        entered, release = Event(), Event()

        def blocked(*args, **kwargs):
            entered.set()
            assert release.wait(5)
            if case == "retired":
                return controller._Controller__lftp.poll_transfers()
            raise RuntimeError("transport unavailable")

        try:
            with patch("controller.transfer_status_runtime.poll_lftp_status", side_effect=blocked) as read, \
                    patch.object(builder, "build_model", wraps=builder.build_model) as render:
                controller.runtime_turn.run()
                assert entered.wait(1)
                render.assert_not_called()
                first = owner.status_future
                assert first is not None
                if case == "retired":
                    controller._Controller__invalidate_transfer_status_locked()
                    state.next_poll_at = datetime.now() + timedelta(seconds=5)
                    release.set()
                    assert first.result(timeout=2).healthy
                if case == "failed":
                    release.set()
                    with pytest.raises(RuntimeError, match="transport unavailable"):
                        first.result(timeout=2)
                builder.request_rebuild()
                controller.runtime_turn.run()
                render.assert_called_once()
                read.assert_called_once()
                assert state.latest is None
                if case == "held":
                    assert owner.status_future is first
                else:
                    assert owner.status_future is None
        finally:
            release.set()


@pytest.mark.parametrize("case", ["stale", "partial", "membership", "identity", "invisible", "stop",
                                  "overlap", "nested", "unscoped", "startup", "dispatch", "refresh", "early",
                                  "builder", "command", "settings"])
def test_ambiguous_peers_leave_normal_intake_in_charge(tmp_path, case):
    with _downloads(tmp_path) as controller:
        native = _active(controller, tmp_path, "one")
        state = controller._lftp_status
        queued, active, mirror = state.rows
        if case == "stale":
            state.expires_at = datetime.now() - timedelta(seconds=1)
        elif case == "partial":
            state.adopted = state.latest = replace(state.latest, complete=False)
        elif case == "membership":
            state.adopted = state.latest = replace(state.latest, census=None)
        elif case == "identity":
            queued.local_path = "changed"
        elif case == "invisible":
            controller._Controller__active_downloading_file_names.pop()
        elif case == "stop":
            controller._Controller__persist.stopped_file_names.add(mirror.file_id)
        elif case in ("overlap", "nested", "unscoped"):
            name = {"overlap": active.name, "nested": mirror.name + "/leaf", "unscoped": "unknown"}[case]
            controller._pending_completions.add((name, None if case == "unscoped" else "one", None))
        elif case == "startup":
            _hold_startup(controller, "one")
        elif case == "dispatch":
            registry = controller._Controller__pending_queues
            assert registry.reserve(queued.file_id, PendingQueueDispatch(
                monotonic(), queued.name, queued.path_pair_id, operation_sequence=registry.next_sequence(queued.file_id)))
        elif case == "builder":
            controller._Controller__model_builder.set_lftp_statuses([active, mirror])
        elif case in ("command", "settings"):
            if case == "command":
                controller._Controller__command_queue.put(object())
            else:
                controller._transfer_settings.changed()
            try:
                assert not controller._Controller__start_peer_poll()
                assert controller._Controller__lftp_owner.status_future is None
                native.assert_not_called()
            finally:
                if case == "command":
                    controller._Controller__command_queue.get_nowait()
            return
        elif case == "refresh":
            controller._Controller__progress_publication_epoch += 1
        else:
            state.next_poll_at = datetime.now() + timedelta(seconds=5)
        with patch.object(controller._Controller__updater, "update") as render:
            controller.runtime_turn.run()
            render.assert_called_once()
            assert controller._Controller__lftp_owner.status_future is None
            native.assert_not_called()
