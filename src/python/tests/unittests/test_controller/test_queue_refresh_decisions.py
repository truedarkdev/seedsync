"""Exercise the actual folder guards while a different set of roots renders."""

from concurrent.futures import ThreadPoolExecutor
from threading import Event, current_thread
import time
from unittest.mock import Mock, patch

from controller import Controller
from controller.folder_commands import FolderWriteAuthority
from controller.folder_write_lifecycle import FolderWrites
from controller.queue_admission import QueueStagingAuthority
from controller.root_renderer import RootRenderer
from lftp import Lftp
from model import ModelFile

from web.handler.controller import ControllerHandler

from .test_independent_download_updates import _downloads, _drive


def _guarded_folders(controller, tmp_path):
    controller.decisions.start()
    persist = controller._Controller__persist
    controller._Controller__persist_controller_path = str(tmp_path / "controller.json")
    controller._Controller__persist_controller_state = lambda: persist.to_file(controller._Controller__persist_controller_path)
    controller._Controller__persist_controller_state()
    controller._Controller__folder_writes = FolderWrites(persist, controller.wake_process, controller.logger)
    cfg = controller._Controller__context.config.lftp
    cfg.protocol, cfg.remote_address, cfg.remote_port, cfg.remote_username = "sftp", "test", 22, "test"
    controller._Controller__context.config.general.exclude_patterns = ""
    controller._Controller__explicit_staging_path_configured = True
    backend = controller._Controller__lftp = Mock(spec=Lftp)
    backend.last_status_poll_healthy = True
    backend._status_with_private_census.return_value = ([], True, True)
    backend.status.return_value = []
    backend.queue.return_value = True
    return backend


def test_two_folder_guards_are_served_inside_one_unrelated_refresh(tmp_path):
    with _downloads(tmp_path) as controller:
        for index in range(16):
            (tmp_path / "one" / "final" / f"local-{index}").write_bytes(b"other")
        controller._Controller__local_scan_process.run_loop()
        _drive(controller, lambda: controller._Controller__model.file_count == 18)
        backend = _guarded_folders(controller, tmp_path)
        owner = controller._Controller__lftp_owner
        keys = [ModelFile.build_file_id("peer", pair) for pair in ("one", "two")]
        worker_ready, render_started = Event(), Event()
        native = FolderWriteAuthority.native_current
        render = RootRenderer.render
        decisions, sent = [], []
        owner_thread = current_thread()

        def guarded(authority, dispatch):
            assert current_thread() is not owner_thread
            worker_ready.set()
            assert render_started.wait(5)
            started = time.monotonic()
            result = native(authority, dispatch)
            decisions.append((dispatch.path_pair_id, result, started, time.monotonic()))
            return result

        def slow_root(renderer, selected, *args, **kwargs):
            if selected[0] not in keys:
                render_started.set()
                time.sleep(0.08)
            return render(renderer, selected, *args, **kwargs)

        def send(name, is_dir, **kwargs):
            assert name == "peer" and is_dir
            sent.append((kwargs["remote_base_dir_path"], time.monotonic()))
            return True

        backend.queue.side_effect = send
        handler = ControllerHandler(controller)

        def request(key):
            callback, completed = handler._ControllerHandler__execute_action(
                Controller.Command.Action.QUEUE, key, handler._queue_action_timeout(),
            )
            assert completed and callback.success, callback.error
            return time.monotonic()

        with patch.object(FolderWriteAuthority, "native_current", guarded), ThreadPoolExecutor(2) as requests:
            try:
                replies = [requests.submit(request, key) for key in keys]
                _drive(controller, lambda: len([op for op in owner.operations() if op.action == "queue"]) == 2)
                assert worker_ready.wait(1)
                assert not any(reply.done() for reply in replies)
                controller._Controller__model_builder.request_rebuild()
                with patch.object(RootRenderer, "render", slow_root):
                    start = time.monotonic()
                    controller.runtime_turn.run()
                    end = time.monotonic()
                assert render_started.is_set() and end - start > 1
            finally:
                render_started.set()
            _drive(controller, lambda: all(reply.done() for reply in replies))
        acknowledgements = [reply.result() for reply in replies]
        assert len(decisions) == len(sent) == 2, (decisions, sent, acknowledgements)
        assert sorted(pair for pair, *_ in decisions) == ["one", "two"]
        for (pair, result, ready, approved), (remote, invoked) in zip(decisions, sent):
            assert result is QueueStagingAuthority.CURRENT
            assert remote == str(tmp_path / pair / "remote")
            assert start <= ready <= approved <= invoked < end
            assert invoked <= acknowledgements[0 if pair == "one" else 1]
