"""A diagnostic sample cannot wait for an unrelated work transaction."""

from concurrent.futures import Future, ThreadPoolExecutor
from threading import RLock
from types import SimpleNamespace

from common.breadcrumb_trace import BreadcrumbTraceCollector
from controller import Controller
from controller.lftp_operation_owner import LftpOperationOwner
from controller.lftp_operation_settlement import LftpOperation
from controller.progress_observation import _record_lftp_status_breadcrumb
from controller.queue_dispatch_registry import QueueDispatchRegistry


def test_status_breadcrumb_emits_while_work_state_is_held():
    trace = BreadcrumbTraceCollector(lambda: True, policy={"default": "off", "rules": {"transfer.lftp": "debug"}})
    controller = Controller.__new__(Controller)
    controller._Controller__context = SimpleNamespace(breadcrumb_trace=trace)
    controller.events = SimpleNamespace()
    controller.events.record = lambda **e: trace.record(
        "model_updater", e["message"], e["details"],
        **{k: v for k, v in e.items() if k not in ("message", "details")},
    )
    controller._Controller__work_state_lock = RLock()
    controller._Controller__lftp = SimpleNamespace(backend_name="lftp")
    owner = controller._Controller__lftp_owner = LftpOperationOwner(lambda: None)
    controller._Controller__pending_queues = QueueDispatchRegistry()
    controller._Controller__bind_transfer_status()
    owner._operations = [LftpOperation("queue", Future())]
    with ThreadPoolExecutor(max_workers=1) as pool:
        with controller._Controller__work_state_lock:
            pool.submit(_record_lftp_status_breadcrumb, controller, [], source="fresh_healthy",
                        fresh=True, healthy=True, poll_due=True).result(timeout=1)
    event, = trace.snapshot()["entries"]
    assert event["details"]["lftp_queue_operation_pending_count"] == 1


def test_aggregate_stops_after_counts_saturate_without_consuming_the_tail():
    from controller.status_observation import StatusObservation
    from lftp import LftpJobStatus

    class Rows:
        def __len__(self):
            return 5000

        def __iter__(self):
            for _ in range(128):
                yield SimpleNamespace(state=LftpJobStatus.State.RUNNING, record_shape="got",
                                      record_field_presence={"bytes": True})
            raise AssertionError("inspected rows beyond the capped aggregate")

    observation = StatusObservation("fresh_healthy", True, True, None, 2, 5000)
    details = observation.details(Rows(), None, None, None, None)
    assert details["active_count"] == details["status_count"] == 128
    assert len(details["record_samples"]) == details["record_presence_counts"]["bytes"] == 16


def test_status_sample_rejects_nonopaque_identifiers_of_the_right_length():
    from controller.status_observation import record_sample

    row = SimpleNamespace(job_correlation="lftp-job:private-filename")
    assert record_sample(row)["job_correlation"] == "unknown"
