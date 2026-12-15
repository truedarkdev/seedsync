from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from common.breadcrumb_trace import BreadcrumbTraceCollector
from controller.scan.scanner_process import ScannerProcess, force_scan_with_caller
from controller.controller import Controller
from tests.unittests.test_controller.test_scan import test_scanner_process as fixtures


def test_force_caller_reaches_final_collector_with_bounded_values():
    collector = BreadcrumbTraceCollector(lambda: True)
    process = ScannerProcess(scanner=fixtures.DummyScanner(), interval_in_ms=0, verbose=False,
                             breadcrumb_trace=collector.create_emitter())
    try:
        force_scan_with_caller(process, "private-pair", caller="final_move")
        process.force_scan("private-pair", caller="private-unknown")
        entries = [entry for entry in collector.snapshot()["entries"] if entry["message"] == "force_scan"]
        assert [entry["details"]["caller"] for entry in entries] == ["final_move", "unspecified"]
        assert [entry["details"]["decision"] for entry in entries] == ["queued", "coalesced_pair"]
        assert "private-pair" not in repr(entries)
        assert "private-unknown" not in repr(entries)
    finally:
        process.close_queues()
        collector.close()


def test_disabled_or_failed_trace_does_not_change_force_request():
    for enabled in (False, True):
        collector = BreadcrumbTraceCollector(lambda: True, policy={"default": "info" if enabled else "off"})
        process = ScannerProcess(scanner=fixtures.DummyScanner(), interval_in_ms=0, verbose=False,
                                 breadcrumb_trace=collector.create_emitter())
        try:
            with patch("controller.scan.scanner_process.time.monotonic_ns", side_effect=RuntimeError("clock")):
                process.force_scan("pair", caller="final_move")
            assert process._ScannerProcess__wake_event.is_set()
            assert list(process._ScannerProcess__scan_target_queue.queue) == ["pair"]
        finally:
            process.close_queues()
            collector.close()


def test_failed_sink_does_not_change_force_request():
    collector = BreadcrumbTraceCollector(lambda: True)
    process = ScannerProcess(scanner=fixtures.DummyScanner(), interval_in_ms=0, verbose=False,
                             breadcrumb_trace=collector.create_emitter())
    try:
        with patch.object(process._ScannerProcess__breadcrumb_trace, "record", side_effect=RuntimeError("sink")):
            process.force_scan("pair", caller="final_move")
        assert process._ScannerProcess__wake_event.is_set()
        assert list(process._ScannerProcess__scan_target_queue.queue) == ["pair"]
    finally:
        process.close_queues()
        collector.close()


def test_failed_trace_gate_does_not_change_force_request():
    class BrokenGate:
        @property
        def is_effectively_enabled(self):
            raise RuntimeError("gate")

    process = ScannerProcess(scanner=fixtures.DummyScanner(), interval_in_ms=0, verbose=False)
    process._ScannerProcess__breadcrumb_trace = BrokenGate()
    try:
        process.force_scan("pair", caller="final_move")
        assert process._ScannerProcess__wake_event.is_set()
        assert list(process._ScannerProcess__scan_target_queue.queue) == ["pair"]
    finally:
        process.close_queues()


def test_real_full_scan_producer_reaches_native_force_collector():
    collector = BreadcrumbTraceCollector(lambda: True)
    process = ScannerProcess(scanner=fixtures.DummyScanner(), interval_in_ms=0, verbose=False,
                             breadcrumb_trace=collector.create_emitter())
    controller = Controller.__new__(Controller)
    controller._Controller__local_scan_process = process
    remote = SimpleNamespace(force_scan=MagicMock(), generation=0)
    controller._Controller__remote_scan_process = remote
    try:
        with patch.dict("os.environ", {"INCOMING_RECOVERY_EXPERIMENTAL_AUTHORITY_TIMEOUT_SECS": "600"}):
            result = controller.scans.request_full_scan()
        assert result["dispatch"] == "both"
        remote.force_scan.assert_called_once_with(None)
        entries = [entry for entry in collector.snapshot()["entries"] if entry["message"] == "force_scan"]
        assert entries[0]["details"]["caller"] == "debug_full_scan"
    finally:
        process.close_queues()
        collector.close()


def test_full_scan_invokes_the_checked_adapter_even_if_its_binding_changes(monkeypatch):
    monkeypatch.setenv("INCOMING_RECOVERY_EXPERIMENTAL_AUTHORITY_TIMEOUT_SECS", "600")
    checked, replaced = MagicMock(), MagicMock()

    class LocalAdapter:
        force_scan = checked
        generation = 11

    local = LocalAdapter()

    class RemoteAdapter:
        generation = 12

        @property
        def force_scan(self):
            local.force_scan = replaced
            return remote

    remote = MagicMock()
    controller = Controller.__new__(Controller)
    controller._Controller__local_scan_process = local
    controller._Controller__remote_scan_process = RemoteAdapter()
    assert controller.scans.request_full_scan()["dispatch"] == "both"
    checked.assert_called_once_with(None)
    replaced.assert_not_called()
    remote.assert_called_once_with(None)


def test_browser_priority_skips_unknown_pairs_and_uses_legacy_fallback():
    from controller.scan.dispatch import prioritize_pair

    local, remote = MagicMock(), SimpleNamespace(force_scan=MagicMock())
    prioritize_pair("unknown", {"scope"}, local, remote)
    local.prioritize_scan.assert_not_called()
    remote.force_scan.assert_not_called()
    prioritize_pair("scope", {"scope"}, local, remote)
    local.prioritize_scan.assert_called_once_with("scope")
    remote.force_scan.assert_called_once_with("scope")
