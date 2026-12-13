from types import SimpleNamespace

import pytest

from controller import Controller
from controller.command_reply import CommandReply, command_dequeued_details, terminal_replies
from model import ModelFile


@pytest.mark.parametrize("broken_recorder", [False, True])
@pytest.mark.parametrize("error,status,guarded", [(None, 0, False), (None, 0, True), ("target unavailable", 409, False)])
def test_dispatch_orders_reply_and_breadcrumb_with_duplicate_waiters(error, status, guarded, broken_recorder):
    file = ModelFile("same-name", False)
    file.path_pair_id = "pair-b"
    command = Controller.Command(Controller.Command.Action.QUEUE, file.file_id)
    calls = []

    def trace(observation):
        assert observation.command is command
        assert observation.callback is callback and observation.count == 2
        calls.append(("trace", observation.index, observation.outcome, observation.status))

    def record(command, message, details, file, event_type="state_transition"):
        calls.append(("breadcrumb", message, tuple(details.items()), command, file, event_type))
        if broken_recorder:
            raise RuntimeError("breadcrumb unavailable")

    callback = SimpleNamespace(on_success=lambda: calls.append(("success",)),
                               on_failure=lambda *args: calls.append(("failure", *args)))
    command.callbacks.extend((callback, callback))
    reply = CommandReply(error, status)
    reply.publish_dispatch(command, file, record, trace, retry_move_reason="busy" if error else None,
                           record_before_reply=guarded)

    if error is None:
        details = (("command", "QUEUE"), ("lifecycle_phase", "dispatch"), ("completion", "accepted"))
        expected = [("trace", 0, "success", 0), ("success",), ("trace", 1, "success", 0), ("success",)]
        expected.insert(0 if guarded else len(expected),
                        ("breadcrumb", "command_finished", details, command, file, "state_transition"))
        assert calls == expected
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


@pytest.mark.parametrize("reply", [CommandReply(), CommandReply("busy", 503)])
def test_owned_queue_reply_delivers_remaining_waiters_when_callbacks_and_observers_raise(reply):
    command = Controller.Command(Controller.Command.Action.QUEUE, "release")
    calls = []

    def broken_callback(*_args):
        calls.append("first")
        raise RuntimeError("disconnected Queue waiter")

    def next_callback(*args):
        calls.append(args)

    def broken_trace(observation):
        assert observation.command is command
        calls.append(("trace", observation.index, observation.outcome, observation.status))
        raise RuntimeError("Queue trace sink unavailable")

    def broken_report():
        calls.append("reported")
        raise RuntimeError("Queue warning sink unavailable")

    command.callbacks.extend((SimpleNamespace(on_success=broken_callback, on_failure=broken_callback),
                              SimpleNamespace(on_success=next_callback, on_failure=next_callback)))
    reply.notify(command, broken_trace, callback_failed=broken_report)

    outcome = "success" if reply.error is None else "failure"
    reply_args = () if reply.error is None else (reply.error, reply.status)
    assert calls == [("trace", 0, outcome, reply.status), "first", "reported",
                     ("trace", 1, outcome, reply.status), reply_args]


@pytest.mark.parametrize("reply", [CommandReply(), CommandReply("busy", 503)])
def test_direct_reply_is_delivered_once_when_trace_raises(reply):
    command = Controller.Command(Controller.Command.Action.QUEUE, "bundle.zip")
    events = []

    def broken_trace(observation):
        events.append(("trace", observation.status))
        raise RuntimeError("trace error")

    command.callbacks.append(SimpleNamespace(
        on_success=lambda: events.append(("success",)),
        on_failure=lambda message, status: events.append((message, status)),
    ))
    reply.notify(command, broken_trace)
    assert events == [("trace", reply.status), ("success",) if reply.error is None else ("busy", 503)]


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


def test_nested_replies_drain_once_despite_transaction_and_observer_failure():
    seen = []

    def fail(*args, **kwargs):
        raise RuntimeError("observer unavailable")

    logger = SimpleNamespace(warning=fail)
    with pytest.raises(ValueError, match="transaction failed"):
        with terminal_replies(logger) as outer:
            outer.append(fail)
            with terminal_replies(logger, outer) as nested:
                nested.append(lambda: seen.append("nested"))
            assert not seen
            outer.append(lambda: seen.append("last"))
            raise ValueError("transaction failed")
    assert seen == ["nested", "last"]
