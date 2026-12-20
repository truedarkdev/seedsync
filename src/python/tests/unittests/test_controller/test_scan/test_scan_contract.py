"""Engine-independent scan execution and scheduling through the production boundary."""

from threading import Event, Thread
from types import SimpleNamespace

import pytest

from controller.scan.contract import IScanner, ScannerError, ScannerResult
from controller.scan.execution import execute_scan
from controller.scan.scanner_process import ScannerProcess, _run_scanner_once
from controller.scan.schedule import ScanSchedule
from system import SystemFile


class AlternateEngine(IScanner):
    source = "remote"

    def __init__(self, fail):
        self.fail = fail

    def set_base_logger(self, base_logger):
        pass

    def set_progress_callback(self, callback):
        self.callback = callback

    def set_scan_target_path_pair_ids(self, targets):
        self.targets = targets

    def scanned_path_pair_ids(self):
        return {"pair"}

    def scan(self):
        assert self.targets == {"pair"}
        root = SystemFile("file", 12)
        self.callback([root], "pair", "Pair", {"file"}, not self.fail, root_scan_outcomes={"file": (True, False)})
        if self.fail:
            raise ScannerError("scan interrupted", recoverable=True)
        return [root]


class Observer:
    def __init__(self, fail):
        self.fail = fail
        self.events = []

    def is_effectively_enabled(self, *args, **kwargs):
        return True

    def record(self, source, message, *args, **kwargs):
        self.events.append(message)
        if self.fail:
            raise RuntimeError("observer unavailable")


@pytest.mark.parametrize("fail", [True, False])
@pytest.mark.parametrize("mode", ["disabled", "enabled", "failing"])
@pytest.mark.parametrize("transport", ["direct", "inline", "pipe"])
def test_scanner_contract(transport, mode, fail):
    engine = AlternateEngine(fail)
    trace = None if mode == "disabled" else Observer(mode == "failing")
    if transport == "direct":
        events = []
        aggregate = execute_scan(
            engine, events.append, scan_target_path_pair_ids={"pair"}, generation=1, session_token="session",
            breadcrumb_trace=trace, flow_id="run",
        )
        assert events[-1] is aggregate
    elif transport == "pipe":
        messages = []
        pipe = SimpleNamespace(send=messages.append, close=lambda: None)
        _run_scanner_once(engine, None, {"pair"}, pipe, trace, "run", None, None, 1, "session", True)
        assert messages[-1][0] == ("recoverable" if fail else "success")
        events = [msg[1] for msg in messages if msg[0] == "result"]
    else:
        process = ScannerProcess(engine, 0, verbose=False, breadcrumb_trace=trace)
        try:
            process.prioritize_scan("pair")
            process.run_loop()
            events = process.pop_results()
        finally:
            process.close_queues()
    assert engine.callback is None and engine.targets is None
    assert len(events) == (2 if fail else 3)
    assert len({event.session_token for event in events}) == 1
    for event in events:
        assert isinstance(event, ScannerResult)
        assert event.producer == "remote"
        assert event.generation == 1 and event.is_targeted_scan
        assert event.session_token and event.scanned_path_pair_ids == {"pair"}
        assert event.root_scan_outcomes_by_pair == {"pair": {"file": (True, False)}}
        assert event.scan_started_at == events[0].scan_started_at
    assert not events[0].is_scan_final
    assert events[0].files[0].path_pair_id == "pair"
    assert events[-1].failed is fail and events[-1].is_scan_final
    assert events[-1].unknown_path_pair_ids == ({"pair"} if fail else set())
    assert events[-1].completed_path_pair_ids == (set() if fail else {"pair"})
    if trace is not None:
        assert ("scan_failed" if fail else "scan_completed") in trace.events


def test_priority_consumes_only_matching_ordinary_requests():
    schedule = ScanSchedule()
    assert schedule.request("pair") == "queued"
    assert schedule.request("peer") == "queued"
    assert schedule.prioritize("pair", {"pair"}, successor=False) == "coalesced_active"
    assert schedule.prioritize("pair", {"pair"}, successor=True) == "queued"
    assert schedule.prioritize("pair", None, successor=True) == "coalesced_pending"
    assert schedule.take() == ({"pair"}, True)
    assert schedule.take() == ({"peer"}, False)
    assert schedule.empty()
    schedule.request(None)
    schedule.prioritize("pair", None, successor=True)
    assert schedule.take() == ({"pair"}, True)
    assert not schedule.empty()
    assert schedule.take() == (None, False)


@pytest.mark.parametrize("fail", [False, True])
def test_terminal_observation_cannot_delay_result_handoff(fail):
    entered, release = Event(), Event()

    class HeldObserver(Observer):
        def record(self, source, message, *args, **kwargs):
            if message in ("scan_completed", "scan_failed"):
                entered.set()
                release.wait(5)
            super().record(source, message, *args, **kwargs)

    process = ScannerProcess(AlternateEngine(fail), 0, verbose=False, breadcrumb_trace=HeldObserver(True))
    process.prioritize_scan("pair")
    worker = Thread(target=process.run_loop)
    worker.start()
    try:
        assert entered.wait(2)
        result = process.pop_latest_result()
        assert result.is_scan_final and result.failed is fail
        assert result.generation == 1 and result.session_token == process.session_token
    finally:
        release.set()
        worker.join(2)
        process.close_queues()
    assert not worker.is_alive()
