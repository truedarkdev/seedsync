"""Retain the last measured bytes while a live PGET changes its staging name."""

import json
import os
import shutil
import sys
from datetime import datetime, timedelta
from threading import Event
from unittest.mock import patch

import pytest

from common import Constants
from model import ModelFile
from tests.unittests.test_controller import test_render_progress as render
from tests.unittests.test_controller.test_render_progress import _blocked, _downloads, _seed, _stream, _Subscriber


def _scan_at_rename(controller, change, temporary, dest):
    """Move after the ordinary or temporary name was tested, before the next stat."""
    exists, isfile = os.path.exists, os.path.isfile
    moved = []

    def observe(check, path):
        present = check(path)
        if not moved and (
                (change == "between" and path == str(dest) and check is exists) or
                (change == "before_stat" and path == str(temporary) and check is isfile)):
            moved.append(temporary.stat().st_ino)
            temporary.rename(dest)
        return present

    with patch("os.path.exists", lambda path: observe(exists, path)), \
            patch("os.path.isfile", lambda path: observe(isfile, path)):
        controller._Controller__active_scan_process.run_loop()
    if change in ("between", "before_stat"):
        assert moved == [dest.stat().st_ino]


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Active inode witnesses")
@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("change", [
    "growth", "rename", "between", "before_stat", "missing", "replacement", "hardlink",
    "wrong_time", "short", "reset", "new_job", "same_percent",
    "epoch", "session", "expired", "stop", "invalidated",
])
def test_cached_preview_during_native_rename(tmp_path, pair, change):
    with _downloads(tmp_path) as controller:
        active = controller._Controller__active_scanner
        active._MultiPathActiveScanner__use_temp_file = True
        for scanner in active._MultiPathActiveScanner__scanners.values():
            scanner.set_lftp_temp_suffix(Constants.LFTP_TEMP_FILE_SUFFIX)
        controller._Controller__context.config.lftp.use_temp_file = True
        total, previous, shown = (10000, 9960, 9990) if change == "same_percent" else (100, 48, 52)

        def checkpoint(base, size):
            base.write_bytes(b"x" * (size + 5))
            base.with_name(base.name + ".lftp-pget-status").write_text(f"size={total}\n0.pos={size}\n")

        def initial(rows):
            active.set_active_files([(n, p, p) for p, n in rows])
            for p, n in rows:
                checkpoint(tmp_path / p / "stage" / (n + ".lftp"), 20)
                if total != 100:
                    (tmp_path / p / "remote" / n).write_bytes(b"x" * total)
            if total != 100:
                controller._Controller__remote_scan_process.run_loop()
            controller._Controller__active_scan_process.run_loop()

        def measured(frame, count):
            return frame.replace("got 20 of 100 (20%)", f"got {count} of {total} ({count * 100 // total}%)")

        factory = render._frame

        def create_frame(*args):
            backend, command = factory(*args)
            command.return_value = measured(command.return_value, 20)
            return backend, command

        with patch.object(render, "_frame", create_frame):
            keys, command = _seed(controller, tmp_path, pair, initial=initial)
        key = keys[-1]
        model = controller._Controller__model
        owner = controller._Controller__lftp_owner
        state = owner.status
        builder = controller._Controller__model_builder
        frame = command.return_value.replace(f"got 20 of {total} ({2000 // total}%)", "got 20 of 100 (20%)")
        listener = _Subscriber(model, key)
        model.add_listener(listener)
        dest = tmp_path / pair / "stage" / "second.bin"
        temporary = dest.with_name(dest.name + ".lftp")
        sidecar = temporary.with_name(temporary.name + ".lftp-pget-status")
        checkpoint(temporary, previous - 3)
        controller._Controller__active_scan_process.run_loop()
        state.refresh_at()
        command.return_value = measured(frame, previous)
        assert controller._get_lftp_status_snapshot() is None
        first = owner.status_future.result(timeout=2)
        assert first.healthy and first.complete
        assert first.statuses[-1].total_transfer_state.size_local == previous
        command.return_value = measured(frame, shown)
        with patch("controller.render_progress._ACTIVE_POLL_INTERVAL", timedelta(seconds=5)), _blocked(controller):
            assert state.adopted.statuses is first.statuses
            listener.ready.clear()
            if not listener.records or listener.records[-1][1] != shown:
                assert listener.ready.wait(1), listener.records
            assert listener.records[-1][1] == shown
        assert model.published_file(key).transferred_size == shown
        assert command.call_count == 2 and owner.status_future is None
        listener.records.clear()

        source = tmp_path / pair / "remote" / dest.name
        if change == "growth":
            checkpoint(temporary, shown - 1)
        else:
            sidecar.unlink()
            if change == "missing":
                temporary.unlink()
            elif change == "replacement":
                shutil.copy2(source, dest)
                temporary.unlink()
            else:
                shutil.copy2(source, temporary)
                if change == "hardlink":
                    os.link(temporary, tmp_path / "linked")
                if change == "wrong_time":
                    os.utime(temporary, (1700000000,) * 2)
                if change == "short":
                    temporary.write_bytes(b"x" * previous)
                if change not in ("between", "before_stat"):
                    temporary.rename(dest)
        _scan_at_rename(controller, change, temporary, dest)
        started, release = Event(), Event()
        response = measured(frame, 0 if change in ("reset", "new_job") else min(total - 1, shown + 8))
        if change == "new_job":
            response = response.replace("[4]", "[7]")

        def delayed(*args, **kwargs):
            started.set()
            assert release.wait(5)
            return response

        command.side_effect = delayed
        invalidated = change in ("epoch", "session", "expired", "stop", "invalidated")
        keep = not invalidated and change not in ("missing", "replacement", "hardlink", "wrong_time", "short")
        stream = _stream(controller, pair)
        try:
            with _blocked(controller):
                assert started.wait(1)
                pending = owner.status_future
                assert pending is not None
                if change == "epoch":
                    controller.transfer_lifecycle.advance(key)
                elif change == "session":
                    controller._Controller__active_scan_process._ScannerProcess__session_token = "new-session"
                elif change == "expired":
                    state.expires_at = datetime.min
                elif change == "stop":
                    controller._Controller__persist.stopped_file_names.add(key)
                elif change == "invalidated":
                    state.healthy_lease = None
            if change == "epoch":
                assert state.adopted is None
            else:
                assert state.adopted.statuses is first.statuses and owner.status_future is pending
            observed = model.published_file(key)
            assert observed.transferred_size == (shown if keep else previous), listener.records
            assert observed.state == ModelFile.State.DOWNLOADING and not observed.final_move_pending
            assert key not in controller._pending_completions
            if keep and change != "growth":
                assert not observed.is_stoppable
                assert observed.download_progress == shown * 100 // total
                assert all(size == shown for _, size in listener.records)
                event = json.loads(next(stream).split("data: ", 1)[1])
                assert next(r for r in event["records"] if r["file_id"] == key)["transferred_size"] == shown
                controller._Controller__active_scan_process.run_loop()
                builder.request_rebuild()
                controller.runtime_turn.run()
                assert owner.status_future is pending and model.published_file(key).transferred_size == shown
                assert all(size == shown for _, size in listener.records)
        finally:
            release.set()
            stream.close()
        fresh = pending.result(timeout=2)
        assert fresh.healthy and fresh.complete
        if invalidated:
            return
        calls = command.call_count
        consume = state.consume

        def settle(*args, **kwargs):
            result = consume(*args, **kwargs)
            if result.fresh_healthy:
                state.refresh_at(datetime.now() + timedelta(seconds=5))
            return result

        with patch.object(state, "consume", settle):
            controller.runtime_turn.run()
        assert state.adopted.statuses is fresh.statuses and owner.status_future is None
        assert command.call_count == calls
        if keep:
            assert model.published_file(key).transferred_size == fresh.statuses[-1].total_transfer_state.size_local
