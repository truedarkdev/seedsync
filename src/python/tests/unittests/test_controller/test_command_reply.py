from types import SimpleNamespace

import pytest

from controller import Controller
from controller.command_reply import CommandReply, command_dequeued_details
from model import ModelFile


@pytest.mark.parametrize("error,status", [(None, 0), ("target unavailable", 409)])
def test_dispatch_orders_reply_and_breadcrumb_with_duplicate_waiters(error, status):
    file = ModelFile("same-name", False)
    file.path_pair_id = "pair-b"
    command = Controller.Command(Controller.Command.Action.QUEUE, file.file_id)
    calls = []

    def trace(traced_command, index, outcome, error_code):
        assert traced_command is command
        calls.append(("trace", index, outcome, error_code))

    def record(command, message, details, file, event_type="state_transition"):
        calls.append(("breadcrumb", message, tuple(details.items()), command, file, event_type))

    callback = SimpleNamespace(on_success=lambda: calls.append(("success",)),
                               on_failure=lambda *args: calls.append(("failure", *args)))
    command.callbacks.extend((callback, callback))
    reply = CommandReply(error, status)
    reply.publish_dispatch(command, file, record, trace, retry_move_reason="busy" if error else None)

    if error is None:
        details = (("command", "QUEUE"), ("lifecycle_phase", "dispatch"), ("completion", "accepted"))
        assert calls == [("trace", 0, "success", 0), ("success",), ("trace", 1, "success", 0), ("success",),
                         ("breadcrumb", "command_finished", details, command, file, "state_transition")]
    else:
        details = (("command", "QUEUE"), ("message", error), ("error_code", status), ("file_name", file.name),
                   ("lifecycle_phase", "dispatch"), ("retry_move_admission_reason", "busy"))
        assert calls == [("breadcrumb", "command_failed", details, command, file, "failure"),
                         ("trace", 0, "failure", status), ("failure", error, status),
                         ("trace", 1, "failure", status), ("failure", error, status)]


def test_direct_reply_preserves_live_waiter_order_and_exception():
    command = Controller.Command(Controller.Command.Action.EXTRACT, "bundle.zip")
    calls = []

    def reject(message, status):
        calls.append((message, status))
        command.callbacks.append(SimpleNamespace(on_failure=raise_callback_error))

    def raise_callback_error(message, status):
        calls.append((message, status))
        raise RuntimeError("callback error")

    command.callbacks.append(SimpleNamespace(on_failure=reject))
    with pytest.raises(RuntimeError, match="callback error"):
        CommandReply("busy", 503).notify(command)
    assert calls == [("busy", 503), ("busy", 503)]


def test_dequeued_details_keep_canonical_name_only_when_resolved():
    file = ModelFile("release", False)
    file.path_pair_id = "pair-a"
    command = Controller.Command(Controller.Command.Action.VALIDATE, file.file_id, origin="auto_queue")
    assert tuple(command_dequeued_details(command, file, 3).items()) == (
        ("command", "VALIDATE"), ("file_name", "release"), ("queue_size", 3), ("origin", "auto_queue"),
    )
    assert tuple(command_dequeued_details(command, None, None).items()) == (
        ("command", "VALIDATE"), ("file_name", file.file_id), ("queue_size", None),
    )
