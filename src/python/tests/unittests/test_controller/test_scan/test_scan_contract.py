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


def test_periodic_successor_yields_only_the_pending_pair_and_cannot_starve_changes(tmp_path, monkeypatch):
    from controller.scan.local_scanner import LocalScanner
    from controller.scan.multi_path_scanner import MultiPathLocalScanner

    now = [100.]
    monkeypatch.setattr("controller.scan.schedule.monotonic", lambda: now[0])
    scanners = []
    for pair in ("one", "two"):
        root = tmp_path / pair
        root.mkdir()
        (root / "leaf").write_bytes(b"old")
        scanners.append(LocalScanner(str(root), False, path_pair_id=pair))
    process = ScannerProcess(MultiPathLocalScanner(scanners), 0, verbose=False)

    def scan():
        process.run_loop()
        aggregate = process.pop_latest_result()
        assert not aggregate.failed and aggregate.is_scan_final
        return {entry.path_pair_id: entry.size for entry in aggregate.files}

    try:
        process.run_init()
        assert scan() == {"one": 3, "two": 3}
        process.allow_completion("one")
        (tmp_path / "one" / "leaf").write_bytes(b"changed")
        (tmp_path / "two" / "leaf").write_bytes(b"peer")
        assert scan() == {"two": 4}
        assert process.root_scan_authority_snapshot("one")[2] == 1
        now[0] += .4
        process.allow_completion("one")
        assert scan() == {"two": 4}
        now[0] += .3
        process.allow_completion("one")
        assert scan() == {"one": 7, "two": 4}
        process.allow_completion("one")
        process.force_scan("one")
        assert scan() == {"one": 7}
        process.allow_completion("one")
        process.force_scan()
        assert scan() == {"one": 7, "two": 4}
        process.allow_completion("one")
        process.prioritize_scan("one", require_successor=True)
        assert scan() == {"one": 7}
        process.allow_completion("one")
        process.allow_completion("two")
        assert scan() == {"one": 7, "two": 4}
        process._ScannerProcess__interval_in_ms = 10_000
        process.allow_completion("one")
        # A long normal cadence already gives the writer a handoff window.
        process._ScannerProcess__interval_in_ms = 0
        assert scan() == {"one": 7, "two": 4}
    finally:
        process.close_queues()


def test_periodic_cadence_uses_the_first_due_pair_and_never_renews_a_deadline(monkeypatch):
    now = [100.]
    monkeypatch.setattr("controller.scan.schedule.monotonic", lambda: now[0])
    schedule = ScanSchedule()
    both = frozenset({"one", "two"})
    schedule.allow_completion("one")
    assert schedule.next_delay(both, .1) == .1
    now[0] += .2
    schedule.allow_completion("two")
    schedule.allow_completion("one")
    assert schedule.next_delay(both, .1) == pytest.approx(.4)
    now[0] += .41
    assert schedule.next_delay(both, 0) == 0
    assert schedule.take(both) == ({"one"}, False)
    schedule.allow_completion("one")
    schedule.request(None)
    assert schedule.next_delay(both, .1) == 0
    assert schedule.take(both) == (None, False)


def test_delivery_cannot_extend_another_pairs_window(monkeypatch):
    now = [100.]
    monkeypatch.setattr("controller.scan.schedule.monotonic", lambda: now[0])
    schedule = ScanSchedule()
    both = frozenset({"one", "two"})
    schedule.allow_completion("one")
    schedule.allow_completion("two")
    now[0] += .7
    schedule.delivered({"one"})
    assert schedule.take(both) == ({"two"}, False)
    schedule.request("one")
    assert schedule.next_delay(both, .1) == 0
    assert schedule.take(both) == ({"one"}, False)


def test_slow_traversal_does_not_consume_the_completion_window(tmp_path, monkeypatch):
    from controller.scan.local_scanner import LocalScanner
    from controller.scan.multi_path_scanner import MultiPathLocalScanner

    (tmp_path / "leaf").write_bytes(b"old")
    now = [100.]
    monkeypatch.setattr("controller.scan.schedule.monotonic", lambda: now[0])
    scanner = MultiPathLocalScanner([LocalScanner(str(tmp_path), False, path_pair_id="one")])
    observed = []

    def result():
        process.allow_completion("one")
        now[0] += 1

    process = ScannerProcess(scanner, 0, verbose=False, result_available_callback=result)
    monkeypatch.setattr(process._ScannerProcess__wake_event, "wait", lambda timeout: observed.append(timeout))
    try:
        process.run_init()
        process.run_loop()
        assert process.pop_latest_result().is_scan_final
        assert observed == [pytest.approx(ScanSchedule.COMPLETION_WINDOW_MS / 1000)]
    finally:
        process.close_queues()


@pytest.mark.parametrize("priority", [False, True])
def test_single_pair_completion_cadence_wakes_for_an_explicit_successor(tmp_path, monkeypatch, priority):
    from controller.scan.local_scanner import LocalScanner
    from controller.scan.multi_path_scanner import MultiPathLocalScanner

    leaf = tmp_path / "leaf"
    leaf.write_bytes(b"old")
    active = True
    scanner = MultiPathLocalScanner([LocalScanner(str(tmp_path), False, path_pair_id="one")])
    process = ScannerProcess(scanner, 0, verbose=False, result_available_callback=lambda:
                             process.allow_completion("one") if active else None)
    wake = process._ScannerProcess__wake_event
    seen = []

    def request(timeout):
        seen.append(timeout)
        assert 0 < timeout <= ScanSchedule.COMPLETION_WINDOW_MS / 1000
        assert process.root_scan_authority_snapshot("one")[2] == 1
        leaf.write_bytes(b"changed")
        if priority:
            process.prioritize_scan("one", require_successor=True)
        else:
            process.force_scan("one")
        assert wake.is_set()
        return True

    monkeypatch.setattr(wake, "wait", request)
    try:
        process.run_init()
        process.run_loop()
        assert len(seen) == 1 and process.pop_latest_result().files[0].size == 3
        active = False
        process.run_loop()
        assert len(seen) == 1 and process.pop_latest_result().files[0].size == 7
        assert process.root_scan_authority_snapshot("one")[2] == 2
    finally:
        process.close_queues()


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


def test_saved_roots_only_reorder_the_first_covering_manifest():
    schedule = ScanSchedule()
    names = ["a", "b", "c"]
    schedule.prefer_roots("one", frozenset({"c", "../outside", "missing"}))
    assert schedule.empty()
    assert schedule.take() == (None, False)
    assert schedule.visit_order("one", names) == ["c", "a", "b"]
    assert schedule.visit_order("two", names) == names
    assert schedule.take() == (None, False)
    assert schedule.visit_order("one", names) == names


def test_retired_root_hints_follow_the_scan_covering_their_pair():
    schedule = ScanSchedule()
    names = ["a", "b", "c"]
    assert schedule.request("one", first=("c", "../outside")) == "queued"
    assert schedule.request("two", first=("b",)) == "queued"
    assert schedule.request(None) == "full_replaced"
    assert schedule.prioritize("one", None, successor=True) == "queued"
    assert schedule.take() == ({"one"}, True)
    assert schedule.visit_order("one", names) == ["c", "a", "b"]
    assert schedule.visit_order("two", names) == names

    # Later requests cannot rewrite a visit already in progress.
    assert schedule.request("one", first=("b",)) == "coalesced_full"
    assert schedule.visit_order("one", names) == ["c", "a", "b"]
    assert schedule.take() == (None, False)
    assert schedule.visit_order("one", names) == ["b", "a", "c"]
    assert schedule.visit_order("two", names) == ["b", "a", "c"]
    assert schedule.visit_order("other", names) == names
    assert schedule.take() == (None, False)
    assert schedule.visit_order("one", names) == ["a", "b", "c"]


def test_completion_preference_preserves_manifest_membership_and_final_order(tmp_path):
    from controller.scan.local_scanner import LocalScanner

    for name in ("a", "b", "c", "d"):
        (tmp_path / name).write_bytes(b"data")
    schedule = ScanSchedule()
    schedule.request(None, first=("d", "c/absent", "missing"))
    schedule.request(None, first=("b",))
    schedule.take()
    scanner = LocalScanner(str(tmp_path), use_temp_file=False)
    scanner.bind_schedule(schedule)
    progress = []
    scanner.set_progress_callback(lambda files, *args: progress.append(([f.name for f in files], *args[:4])))
    result = scanner.scan()
    assert progress[0][3] == {"a", "b", "c", "d"}
    assert [names for names, *_ in progress[1:-1]] == [["b"], ["d"], ["a"], ["c"]]
    assert progress[-1][4] is True
    assert [file.name for file in result] == ["a", "b", "c", "d"]
