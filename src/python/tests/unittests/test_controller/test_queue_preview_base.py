"""A second Queue interrupts both writers after a preview has been adopted."""

import os
from contextlib import ExitStack
from datetime import datetime
from threading import Event
from unittest.mock import patch

import pytest

from common import Constants
from controller import Controller
from controller.render_progress import RenderProgress
from model import ModelFile
from tests.unittests.test_controller.test_independent_download_updates import _downloads, _drive, _submit
from tests.unittests.test_controller.test_render_progress import _blocked, _stage_backed_jobs, _Subscriber
from tests.unittests.test_controller.test_scan.test_partial_coverage import _denied, _during_local_scan


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("event", ["advance", "reset", "restart", "stopped", "changed", "cancelled", "expired", "replaced"])
def test_disjoint_queue_after_preview_adoption(tmp_path, pair, event):
    final = tmp_path / "one" / "final"
    with _downloads(tmp_path) as controller, _denied(final / "unrelated"):
        local = controller._Controller__local_scan_process
        for scanner in local._ScannerProcess__scanner._MultiPathLocalScanner__scanners:
            scanner._LocalScanner__use_temp_file = True
            for source in (scanner._LocalScanner__scanner, scanner._LocalScanner__staging_scanner):
                source.set_lftp_temp_suffix(Constants.LFTP_TEMP_FILE_SUFFIX)
        (final / "a-hold").mkdir()
        local.run_loop()
        controller.runtime_turn.run()
        (tmp_path / pair / "remote" / "extra.bin").write_bytes(b"x" * 100)
        keys, command = _stage_backed_jobs(controller, tmp_path, "one", waiting=0)
        state = controller._lftp_status
        model = controller._Controller__model
        owner = controller._Controller__lftp_owner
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
        assert model.get_file(keys[0]).transferred_size == 30
        scans = controller.scans
        survey = scans.evidence().progressive.partial_inventory("one")
        assert survey is not None
        assert survey.observe("other.bin").state == "absent"

        engine = controller._Controller__lftp
        builder = controller._Controller__model_builder
        epoch = state.adopted.epoch
        base = [builder.get_lftp_status(k) for k in keys]
        listeners = [_Subscriber(model, k) for k in keys]
        for listener in listeners:
            model.add_listener(listener)
        first = ModelFile.build_file_id("waiting.bin", "one")
        second = ModelFile.build_file_id("extra.bin", pair)
        with _during_local_scan(local, "a-hold"), patch.object(engine, "queue", return_value=True) as launch:
            answer = _submit(controller, Controller.Command.Action.QUEUE, first)
            with patch.object(controller, "_get_lftp_status_snapshot", return_value=None):
                _drive(controller, lambda: answer)
            assert answer == ["ok"] and launch.call_count == 1
            assert controller._Controller__progress_publication_epoch == epoch + 1
            lines = frame.splitlines(keepends=True)
            lines.insert(4, "\tCommands queued:\n"
                         f"\t1. pget -c {tmp_path / 'one' / 'remote' / 'waiting.bin'} -o {tmp_path / 'one' / 'stage'}/\n")
            frame = "".join(lines)
            sent, release, gate, seen = Event(), Event(), Event(), Event()
            previews = []
            command.reset_mock()
            post_queue, first_preview = Event(), Event()

            def read(*a, **k):
                if command.call_count == 1:
                    assert gate.wait(3)
                    return count(40)
                if command.call_count == 2:
                    assert first_preview.wait(3)
                    return count(45)
                if command.call_count == 3:
                    return count(50)
                assert post_queue.wait(4)
                return count(0 if event == "reset" else 60)

            command.side_effect = read
            observe = RenderProgress.observe

            def measured(lane, poll):
                result = observe(lane, poll)
                previews.append(poll.future)
                if lane.receipt is not None and len(previews) == 3:
                    assert all(root.adopted_preview for root in lane.roots.values())
                    state.refresh_at(state.expires_at)
                    seen.set()
                    assert release.wait(4)
                return result

            launch.side_effect = lambda *a, **k: sent.set() or True
            try:
                with ExitStack() as stack, patch.object(RenderProgress, "observe", measured):
                    with _blocked(controller):
                        pending = owner.status_future
                        gate.set()
                        now = pending.result(timeout=2)
                        assert all(listener.ready.wait(1) for listener in listeners)
                        assert [model.published_file(k).transferred_size for k in keys] == [40, 40]
                        first_preview.set()
                        assert seen.wait(2)
                        assert state.adopted.statuses is now.statuses
                        assert previews[0] is pending and len(set(previews)) == command.call_count == 3
                        assert [model.get_file(k).transferred_size for k in keys] == [30, 30]
                        assert [model.published_file(k).transferred_size for k in keys] == [50, 50]
                        for index, key in enumerate(keys):
                            current = builder.get_lftp_status(key)
                            assert current.total_transfer_state.size_local == 40
                            assert builder.preview_regular(current, base[index], model.get_file(key),
                                                           retained=model.active_progress_overlay(key))
                        if event == "restart":
                            controller._Controller__active_scan_process._ScannerProcess__session_token = "new"
                        elif event == "expired":
                            state.expires_at = datetime.min
                        elif event == "replaced":
                            path = tmp_path / "one" / "stage" / "other.bin.lftp"
                            other = path.with_suffix(".new")
                            other.write_bytes(path.read_bytes())
                            other.replace(path)
                            controller._Controller__active_scan_process.run_loop()
                        elif event == "stopped":
                            controller._Controller__persist.stopped_file_names.add(keys[0])
                        elif event == "changed":
                            builder.get_lftp_status(keys[0]).id += 7
                        elif event == "cancelled":
                            launch.side_effect = lambda *a, **k: sent.set() or False
                        # Keep the next scripted poll for the first post-confirmation turn.
                        stack.enter_context(patch.object(controller, "_get_lftp_status_snapshot", return_value=None))
                        answer = _submit(controller, Controller.Command.Action.QUEUE, second)
                        release.set()
                        assert sent.wait(1)
                    _drive(controller, lambda: answer)
                assert launch.call_count == 2
                if event == "cancelled":
                    assert len(answer) == 1 and answer[0][1] == 500
                    assert controller._Controller__progress_publication_epoch == epoch + 1
                else:
                    assert answer == ["ok"] and controller._Controller__progress_publication_epoch == epoch + 2
                expected = [50, 50]
                if event in ("expired", "restart"):
                    expected = [30, 30]
                elif event in ("changed", "stopped", "replaced"):
                    expected = [30, 50]
                assert [model.published_file(k).transferred_size for k in keys] == expected
                if event not in ("advance", "reset"):
                    return
                lines.insert(5, f"\t2. pget -c {tmp_path / pair / 'remote' / 'extra.bin'} -o {tmp_path / pair / 'stage'}/\n")
                frame = "".join(lines)
                with _blocked(controller):
                    later = owner.status_future
                    assert later is not None and not later.done()
                assert [model.published_file(k).transferred_size for k in keys] == [50, 50]
                for listener in listeners:
                    values = [n for _, n in listener.records]
                    assert values[:3] == [40, 45, 50] and all(n == 50 for n in values[3:])
                post_queue.set()
                result = later.result(timeout=2)
                assert result.healthy and result.complete and len(result.statuses) == 4
                with patch.object(state, "consume", settle):
                    controller.runtime_turn.run()
                assert state.adopted.statuses is result.statuses and command.call_count == 4
                assert [model.published_file(k).transferred_size for k in keys] == [0 if event == "reset" else 60] * 2
            finally:
                first_preview.set()
                post_queue.set()
                release.set()
                gate.set()
