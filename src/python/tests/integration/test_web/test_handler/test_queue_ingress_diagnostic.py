from unittest.mock import patch

import pytest
from common.breadcrumb_trace import BreadcrumbTraceCollector
from controller.controller import Controller
from model import ModelError
from tests.integration.test_web.test_handler import test_controller as web_fixtures
from tests.unittests.test_controller import test_controller as controller_fixtures
from web.handler.controller import ControllerHandler, WebResponseActionCallback


def test_authenticated_queue_request_emits_three_private_boundaries():
    web = web_fixtures.TestControllerHandler()
    web.setUp()
    owner = controller_fixtures.TestController()
    owner.setUp()
    controller = owner.controller
    collector = BreadcrumbTraceCollector(lambda: True, policy={
        "default": "off", "rules": {"queue.admission": "info"},
    })
    controller._Controller__context.breadcrumb_trace = collector
    controller.get_model_file_command_identities = lambda: (("private-root", "private-root", None),)
    queue_command = controller.queue_command

    def submit_and_complete(command):
        queue_command(command)
        for index, callback in enumerate(command.callbacks):
            controller._Controller__record_queue_callback_trace(command, index, "success")
            callback.on_success()

    controller.queue_command = submit_and_complete
    web.web_app_builder.controller_handler = ControllerHandler(controller, local_path=web.temp_dir)
    web.web_app = web.web_app_builder.build()
    web.test_app = web.build_browser_test_app(auth_secret=web.integration_admin_secret)
    try:
        response = web.test_app.post("/server/command/queue/private-root")
        assert response.status_int == 200
        events = [entry for entry in collector.snapshot()["entries"] if entry["message"] == "queue_ingress"]
        assert [entry["details"]["phase"] for entry in events] == [
            "handler_enter", "queue_put", "callback", "before_wait", "wait_return",
        ]
        assert [entry["details"].get("outcome") for entry in events if entry["details"]["phase"] in
                {"callback", "wait_return"}] == ["success", "success"]
        assert len({entry["corr_id"] for entry in events}) == 1
        assert "private-root" not in repr(events)
        assert controller._Controller__command_queue.qsize() == 1
    finally:
        owner.doCleanups()
        web.tearDown()
        web.doCleanups()


@pytest.mark.parametrize("mode", ["enabled", "disabled", "sink_failure"])
def test_authenticated_bulk_queue_traces_each_item_without_changing_results(mode):
    web = web_fixtures.TestControllerHandler()
    web.setUp()
    owner = controller_fixtures.TestController()
    owner.setUp()
    controller = owner.controller
    rules = {"queue.admission": "info", "queue.readiness": "info"} if mode != "disabled" else {}
    collector = BreadcrumbTraceCollector(lambda: True, policy={"default": "off", "rules": rules})

    def fail_record(*args, **kwargs):
        raise RuntimeError("diagnostic failure")

    if mode == "sink_failure":
        collector.record = fail_record
    controller._Controller__context.breadcrumb_trace = collector
    controller.get_model_file_command_identities = lambda: ()
    queue_command = controller.queue_command

    def submit(command):
        queue_command(command)
        if command.filename == "private-success":
            controller._Controller__record_queue_callback_trace(command, 0, "success")
            command.callbacks[0].on_success()

    controller.queue_command = submit
    web.web_app_builder.controller_handler = ControllerHandler(controller, local_path=web.temp_dir)
    web.web_app = web.web_app_builder.build()
    web.test_app = web.build_browser_test_app(auth_secret=web.integration_admin_secret)
    try:
        with patch.object(ControllerHandler, "_QUEUE_ACTION_TIMEOUT", 0.01):
            response = web.test_app.post_json("/server/command/bulk/queue", {
                "filenames": ["private-timeout", "private-success", "private-success"],
            }, status=400)
        assert "1 succeeded, 1 failed" in response.text
        assert "'private-timeout': Operation timed out" in response.text
        commands = [controller._Controller__command_queue.get_nowait() for _ in range(2)]
        assert [command.filename for command in commands] == ["private-timeout", "private-success"]
        assert controller._Controller__command_queue.empty()

        entries = collector.snapshot()["entries"]
        ingress = [entry for entry in entries if entry["message"] == "queue_ingress"]
        waits = [entry for entry in entries if entry["message"] == "queue_http_wait"]
        if mode != "enabled":
            assert not ingress and not waits
            return
        assert "private-" not in repr(ingress + waits)
        assert len({entry["corr_id"] for entry in ingress}) == 2
        assert [entry["details"]["outcome"] for entry in ingress
                if entry["details"]["phase"] == "wait_return"] == ["timeout", "success"]
        assert [entry["details"]["outcome"] for entry in waits] == ["timeout", "success"]
        assert all(type(entry["details"].get("duration_ms")) is int for entry in waits)
    finally:
        owner.doCleanups()
        web.tearDown()
        web.doCleanups()


def test_coalesced_callbacks_keep_their_own_request_tokens():
    owner = controller_fixtures.TestController()
    owner.setUp()
    controller = owner.controller
    collector = BreadcrumbTraceCollector(lambda: True, policy={
        "default": "off", "rules": {"queue.admission": "info"},
    })
    controller._Controller__context.breadcrumb_trace = collector
    try:
        first, second = controller.begin_queue_ingress_trace(), controller.begin_queue_ingress_trace()
        command = Controller.Command(Controller.Command.Action.QUEUE, "root")
        command.queue_ingress_token = first
        for token in (first, second):
            callback = WebResponseActionCallback()
            callback.queue_ingress_token = token
            command.add_callback(callback)
        controller._Controller__notify_queue_failure_callbacks(command, "test", 409)
        events = [row for row in collector.snapshot()["entries"]
                  if row["message"] == "queue_ingress" and row["details"]["phase"] == "callback"]
        assert {row["corr_id"] for row in events} == {"queue-ingress:" + first, "queue-ingress:" + second}
        assert all(row["details"]["outcome"] == "failure" for row in events)
        assert all(callback.success is False for callback in command.callbacks)
    finally:
        owner.doCleanups()


def test_queue_wait_timeout_keeps_request_token():
    owner = controller_fixtures.TestController()
    owner.setUp()
    controller = owner.controller
    collector = BreadcrumbTraceCollector(lambda: True, policy={
        "default": "off", "rules": {"queue.admission": "info"},
    })
    controller._Controller__context.breadcrumb_trace = collector
    handler = ControllerHandler(controller)
    token = controller.begin_queue_ingress_trace()
    try:
        callback, completed = handler._ControllerHandler__execute_action(
            Controller.Command.Action.QUEUE, "root", timeout=0, ingress_token=token,
        )
        assert not completed and callback.success is None
        events = [row for row in collector.snapshot()["entries"]
                  if row["message"] == "queue_ingress" and row["details"]["phase"] == "wait_return"]
        assert len(events) == 1 and events[0]["corr_id"] == "queue-ingress:" + token
        assert events[0]["details"]["outcome"] == "timeout"
    finally:
        owner.doCleanups()


def test_actual_dequeue_and_failure_share_request_token():
    owner = controller_fixtures.TestController()
    owner.setUp()
    controller = owner.controller
    collector = BreadcrumbTraceCollector(lambda: True, policy={
        "default": "off", "rules": {"queue.admission": "info"},
    })
    controller._Controller__context.breadcrumb_trace = collector
    token = controller.begin_queue_ingress_trace()
    command = Controller.Command(Controller.Command.Action.QUEUE, "missing")
    command.queue_ingress_token = token
    callback = WebResponseActionCallback()
    callback.queue_ingress_token = token
    command.add_callback(callback)
    controller._Controller__model.get_file.side_effect = ModelError("missing")
    try:
        controller.queue_command(command)
        controller._Controller__process_commands()
        events = [row for row in collector.snapshot()["entries"] if row["message"] == "queue_ingress"]
        assert [row["details"]["phase"] for row in events] == ["handler_enter", "queue_put", "dequeued", "callback"]
        assert len({row["corr_id"] for row in events}) == 1
        assert events[-1]["details"]["outcome"] == "failure" and callback.success is False
    finally:
        owner.doCleanups()


def test_queue_failure_callback_before_wait_keeps_request_token():
    owner = controller_fixtures.TestController()
    owner.setUp()
    controller = owner.controller
    collector = BreadcrumbTraceCollector(lambda: True, policy={
        "default": "off", "rules": {"queue.admission": "info"},
    })
    controller._Controller__context.breadcrumb_trace = collector
    handler = ControllerHandler(controller)
    token = controller.begin_queue_ingress_trace()

    def reject(command):
        controller._Controller__record_queue_callback_trace(command, 0, "failure", 409)
        command.callbacks[0].on_failure("rejected", 409)

    try:
        with patch.object(controller, "queue_command", side_effect=reject):
            callback, completed = handler._ControllerHandler__execute_action(
                Controller.Command.Action.QUEUE, "root", timeout=0, ingress_token=token,
            )
        assert completed and callback.success is False
        events = [row for row in collector.snapshot()["entries"]
                  if row["message"] == "queue_ingress" and row["details"]["phase"] in {"callback", "wait_return"}]
        assert [row["details"]["outcome"] for row in events] == ["failure", "failure"]
        assert all(row["corr_id"] == "queue-ingress:" + token for row in events)
    finally:
        owner.doCleanups()


def test_disabled_ingress_does_not_generate_token_or_clock():
    owner = controller_fixtures.TestController()
    owner.setUp()
    controller = owner.controller
    controller._Controller__context.breadcrumb_trace = BreadcrumbTraceCollector(
        lambda: True, policy={"default": "info"},
    )
    try:
        with patch("controller.controller.secrets.token_hex", side_effect=AssertionError("token")), \
                patch("controller.controller.time.monotonic_ns", side_effect=AssertionError("clock")):
            assert controller.begin_queue_ingress_trace() is None
    finally:
        owner.doCleanups()


@pytest.mark.parametrize("failure", ["token", "clock", "sink", "gate"])
def test_ingress_failures_do_not_prevent_queue_insertion(failure):
    owner = controller_fixtures.TestController()
    owner.setUp()
    controller = owner.controller
    collector = BreadcrumbTraceCollector(lambda: True, policy={
        "default": "off", "rules": {"queue.admission": "info"},
    })
    controller._Controller__context.breadcrumb_trace = collector
    target = {
        "token": "controller.controller.secrets.token_hex",
        "clock": "controller.controller.time.monotonic_ns",
        "sink": "common.breadcrumb_trace.BreadcrumbTraceCollector.record",
        "gate": "common.breadcrumb_trace.BreadcrumbTraceCollector.is_explicitly_configured",
    }[failure]
    try:
        with patch(target, side_effect=RuntimeError("diagnostic failure")):
            token = controller.begin_queue_ingress_trace()
            command = Controller.Command(Controller.Command.Action.QUEUE, "root")
            command.queue_ingress_token = token
            controller.queue_command(command)
        assert controller._Controller__command_queue.get_nowait() is command
    finally:
        owner.doCleanups()
