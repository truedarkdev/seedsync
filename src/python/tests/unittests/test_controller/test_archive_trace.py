from unittest.mock import Mock

import pytest

from controller.archive_trace import ArchiveTrace


def test_nested_selection_requires_the_exact_id_and_never_just_a_name(monkeypatch):
    identifier = '["pair","root/child"]'
    monkeypatch.setenv("SEEDSYNC_TARGET_ARCHIVE_TRACE_FILE_ID", identifier)
    trace = ArchiveTrace(Mock(), "model_builder")
    assert trace.matches("child", identifier, root=False)
    assert not trace.matches("root/child", "different", root=False)
    assert trace.matches("root/child", "different")


@pytest.mark.parametrize("selector", ["", "  ", "selected"])
def test_unselected_or_disabled_trace_does_not_evaluate_payload(monkeypatch, selector):
    monkeypatch.setenv("SEEDSYNC_TARGET_ARCHIVE_TRACE_FILE_ID", selector)
    gate, build = Mock(), Mock()
    gate.is_effectively_enabled.return_value = False
    trace = ArchiveTrace(Mock(), "extract_process", gate)
    trace.emit("test", build)
    build.assert_not_called()
    if selector.strip():
        gate.is_effectively_enabled.assert_called_once_with("extract_process", "info")
    else:
        gate.is_effectively_enabled.assert_not_called()


def test_failed_emission_is_retryable_and_deduplication_is_per_producer(monkeypatch):
    monkeypatch.setenv("SEEDSYNC_TARGET_ARCHIVE_TRACE_FILE_ID", "selected")
    first = ArchiveTrace(Mock(), "controller")
    peer = ArchiveTrace(Mock(), "controller")
    first.logger.info.side_effect = [OSError(), None]
    first.emit("test", Mock(side_effect=RuntimeError()))
    first.emit("test", {"invalid": object()})
    first.logger.info.assert_not_called()
    for _ in range(3):
        first.emit("test", {"count": 1})
        peer.emit("test", {"count": 1})
    assert first.logger.info.call_count == 2
    peer.logger.info.assert_called_once()


def test_disabled_and_ambiguous_extractions_do_not_scan_or_emit(monkeypatch):
    monkeypatch.delenv("SEEDSYNC_TARGET_ARCHIVE_TRACE_FILE_ID", raising=False)
    trace, model = ArchiveTrace(Mock(), "controller"), Mock()
    trace.extraction(model, "selected", False, file_id="exact")
    model.get_file.assert_not_called()
    trace.selector = "selected"
    model.get_file.side_effect = LookupError("ambiguous")
    trace.extraction(model, "selected", False)
    model.get_file.assert_called_once_with("selected")
    model.get_file_ids.assert_not_called()
    trace.logger.info.assert_not_called()
