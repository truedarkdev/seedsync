"""Exercise guarded child Queue through the authenticated controller handler."""
import threading
import time
from types import SimpleNamespace
from unittest.mock import MagicMock
from urllib.parse import urlencode

import pytest
from webtest import TestApp as WebTestApp

from controller import Controller
from controller.queue_admission import ChildQueueGuard
from lftp import Lftp, LftpJobStatus
from model import Model, ModelFile
from web import WebAppBuilder
from tests.integration.test_web.test_handler import test_controller as handler_fixture
from tests.unittests.test_controller import test_controller as controller_fixture


@pytest.mark.parametrize("case", [
    "child", "ancestor", "incomplete", "unhealthy", "superseded", "source_changed", "queued_stop",
    "duplicate_pending", "expired", "clear",
])
def test_guarded_child_queue_requires_clear_current_census(case):
    controller_test = controller_fixture.TestController()
    controller_test.setUp()
    handler_test = handler_fixture.TestControllerHandler()
    handler_test.setUp()
    controller = controller_test.controller
    pair_id = "pair-a"
    root = ModelFile("root", True)
    root.path_pair_id = pair_id
    child = ModelFile("child.bin", False)
    child.path_pair_id = pair_id
    child.remote_size = 1072
    child.local_size = 1072
    child.remote_has_transferable_content = True
    root.add_child(child)
    sibling = ModelFile("held.bin", False)
    sibling.path_pair_id = pair_id
    root.add_child(sibling)
    model = Model()
    model.add_file(root)
    controller._Controller__model = model
    controller._Controller__model_lock = threading.RLock()
    controller._refresh_model_file_command_identities_locked()
    controller._Controller__path_pairs_by_id = {
        pair_id: SimpleNamespace(remote_path="/remote/a", local_path="/local/a"),
    }
    controller._Controller__path_pair_staging_paths = {pair_id: "/stage/a"}
    controller._Controller__scan_authority_tokens = {side: {pair_id: (side, 1)} for side in ("local", "remote")}
    transaction = threading.RLock()
    controller._Controller__persist.state_transaction.side_effect = lambda: transaction
    source_identity = (1072, 1700000000)
    persist = controller._Controller__persist
    persist.stopped_file_names = {root.file_id, sibling.file_id}
    persist.resume_source_identities = {child.file_id: source_identity}
    persist.move_failure_counts[child.file_id] = 1
    controller._Controller__model_builder.get_remote_resume_source_identity.return_value = source_identity
    backend = Lftp.__new__(Lftp)
    backend._Lftp__last_command_timed_out = False
    backend.queue = MagicMock(return_value=True)
    controller._Controller__lftp = backend
    entered = threading.Event()
    release = threading.Event()
    rows = []
    if case in ("child", "ancestor"):
        name = child.full_path if case == "child" else root.full_path
        kind = LftpJobStatus.Type.GET if case == "child" else LftpJobStatus.Type.MIRROR
        row = LftpJobStatus(1, kind, LftpJobStatus.State.QUEUED, name, "",
                            remote_path="/remote/a/" + name, local_path="/stage/a/" + name)
        row.path_pair_id = pair_id
        rows.append(row)

    def census():
        entered.set()
        assert release.wait(3)
        return rows, case != "unhealthy", case != "incomplete"

    backend._status_with_private_census = MagicMock(side_effect=census)
    app = WebAppBuilder(handler_test.context, controller, handler_test.auto_queue_persist,
                        handler_test.auth_store).build()
    client = WebTestApp(app, extra_environ={"HTTP_AUTHORIZATION": "Bearer " + handler_test.integration_admin_secret})
    path = "/server/command/queue/child.bin?" + urlencode({"file_id": child.file_id, "path_pair_id": pair_id})
    replies = []
    caller = threading.Thread(target=lambda: replies.append(client.post(path, expect_errors=True)))
    try:
        caller.start()
        cutoff = time.monotonic() + 2
        while controller._Controller__command_queue.empty() and time.monotonic() < cutoff:
            time.sleep(.005)
        controller._Controller__process_commands()
        assert entered.wait(1)
        assert not replies
        assert persist.move_failure_counts[child.file_id] == 1
        dispatch = controller._Controller__pending_queues[child.file_id]
        guard = dispatch.queue_guard
        assert isinstance(guard, ChildQueueGuard)
        if case == "superseded":
            controller._Controller__path_pair_refresh_generation += 1
        if case == "source_changed":
            controller._Controller__model_builder.get_remote_resume_source_identity.return_value = (1072, 1700000001)
        if case == "queued_stop":
            controller.queue_command(Controller.Command(Controller.Command.Action.STOP, root.file_id))
        if case == "expired":
            guard.command.queue_deadline_monotonic = time.monotonic() - 1
        if case == "duplicate_pending":
            duplicate = Controller.Command(Controller.Command.Action.QUEUE, child.file_id)
            waiter = MagicMock()
            duplicate.add_callback(waiter)
            controller.queue_command(duplicate)
            controller._Controller__process_commands()
            waiter.on_failure.assert_called_once()
            assert waiter.on_failure.call_args.args[1] == 409
            waiter.on_success.assert_not_called()
            backend.queue.assert_not_called()
        release.set()
        controller._Controller__lftp_owner._operations[0].future.result(timeout=2)
        controller._Controller__drain_lftp_operations()
        controller._Controller__drain_lftp_operations()
        assert dispatch.queue_guard is None
        caller.join(2)
        assert not caller.is_alive()
        assert len(replies) == 1
        assert persist.stopped_file_names == {root.file_id, sibling.file_id}
        if case in ("clear", "duplicate_pending"):
            assert replies[0].status_code == 200
            backend.queue.assert_called_once()
            assert child.file_id not in persist.move_failure_counts
        else:
            assert replies[0].status_code == 409
            backend.queue.assert_not_called()
            assert child.file_id not in controller._Controller__pending_queues._pending
            assert persist.move_failure_counts[child.file_id] == 1
    finally:
        release.set()
        caller.join(3)
        executor = controller._Controller__lftp_owner._executor
        if executor is not None:
            executor.shutdown(wait=True)
        handler_test.tearDown()
        controller_test.doCleanups()
