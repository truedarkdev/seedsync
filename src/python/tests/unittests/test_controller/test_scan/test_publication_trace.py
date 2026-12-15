"""Scan publication diagnostics use bounded reads of the settled state."""

from contextlib import contextmanager
from datetime import datetime
from threading import Lock
from types import SimpleNamespace
from unittest.mock import Mock

from common.breadcrumb_trace import opaque_trace_correlation
from controller.scan import status_publication_trace
from controller.scan.progressive import _ProgressiveScanAccumulator
from controller.scan.publication_trace import ScanPublicationTrace
from controller.scan.scanner_process import ScannerResult
from model import ModelFile


def test_pair_sampling_keeps_exact_total_and_checks_only_selected_standing_pairs():
    pairs = {f"pair-{index:05d}" for index in range(10_000)}
    selected = sorted(pairs)[:8]
    result = ScannerResult(
        datetime.now(), [], scanned_path_pair_ids=pairs, generation=8,
        session_token="scan-a", is_progress=True, is_scan_final=False,
    )
    accumulator = _ProgressiveScanAccumulator()
    accumulator.apply([ScannerResult(
        datetime.now(), [], scanned_path_pair_ids={selected[0]}, completed_path_pair_ids={selected[0]},
        full_snapshot_path_pair_ids={selected[0]}, generation=7, session_token="scan-a",
        is_progress=True, is_full_snapshot=True,
    )])
    assert accumulator.pair_scan_membership(selected[0]) == (True, False)
    accumulator.pair_scan_membership = Mock(wraps=accumulator.pair_scan_membership)
    accumulator.completed_pairs = Mock(side_effect=AssertionError("copied all completed pairs"))
    accumulator.incomplete_pairs = Mock(side_effect=AssertionError("copied all incomplete pairs"))
    controller = SimpleNamespace(_Controller__progressive_remote_scan_state=accumulator)
    emitter = SimpleNamespace(record=Mock())

    ScanPublicationTrace(emitter).record(controller, None, result, {"publication_id": 1})

    details = [call.args[2] for call in emitter.record.call_args_list]
    assert [row["target_correlation"] for row in details] == [
        opaque_trace_correlation("scan-pair|" + pair) for pair in selected
    ]
    assert [(row["pair_index"], row["pair_total"], row["pair_truncated"]) for row in details] == [
        (index, len(pairs), True) for index in range(8)
    ]
    assert [call.args[0] for call in accumulator.pair_scan_membership.call_args_list] == selected
    assert [row["standing_scan"][9] for row in details] == [True] + [False] * 7
    accumulator.completed_pairs.assert_not_called()
    accumulator.incomplete_pairs.assert_not_called()


class _StatusPrefix(list):
    def __init__(self, value, limit):
        super().__init__([value] * 10_000)
        self.limit = limit
        self.reads = 0

    def __iter__(self):
        for item in super().__iter__():
            self.reads += 1
            assert self.reads <= self.limit
            yield item


def test_status_publication_keeps_model_reads_and_numeric_emission_in_distinct_lock_scopes(monkeypatch):
    model_lock = Lock()
    publication = {"publication_id": 2, "model_version": 7}
    file_id = ModelFile.build_file_id("root", "pair")
    status = SimpleNamespace(name="root", path_pair_id="pair", file_id=file_id,
                             job_correlation="lftp-job:0123456789abcdef")
    model_file = SimpleNamespace(
        file_id=file_id, name=status.name, local_present=True, remote_present=True,
        transferred_size=8, local_size=8, remote_size=10, display_size_total=10,
    )
    raw, filtered, consumed = (_StatusPrefix(status, limit) for limit in (2, 0, 2))
    emitted = []
    numeric = []

    def read_model(key):
        assert model_lock.locked()
        assert key == file_id
        return model_file

    def record_numeric(subject, phase, details):
        assert not model_lock.locked()
        numeric.append((subject, phase, details["selected_bytes"], details["epoch"]))

    def emit(_source, _message, details, **_metadata):
        assert not model_lock.locked()
        emitted.append(details)

    tracer = Mock(return_value=SimpleNamespace(record_numeric=record_numeric))
    monkeypatch.setattr(status_publication_trace, "root_progress_tracer", tracer)
    model = SimpleNamespace(version=7, published_file=Mock(side_effect=read_model))
    controller = SimpleNamespace(
        _Controller__model=model, _Controller__model_lock=model_lock,
        _Controller__scan_authority_snapshot=publication, _Controller__progress_publication_epoch=4,
        _Controller__context=SimpleNamespace(breadcrumb_trace=object()),
    )
    builder = SimpleNamespace(
        get_lftp_status={file_id: status}.get,
        get_local_source_root=lambda _: object(), get_remote_source_root=lambda _: object(),
    )

    status_publication_trace.StatusPublication(
        raw_statuses=raw, filtered_statuses=filtered, consumed_statuses=consumed, raw_status_id_counts={file_id: 1},
        active_status_file_ids={file_id}, malformed_status_file_ids=set(),
        status_source="fresh_healthy", status_fresh=True, status_healthy=True,
    ).record(SimpleNamespace(record=emit), controller, publication, builder)

    assert (raw.reads, filtered.reads, consumed.reads) == (2, 0, 2)
    assert model.published_file.call_count == 4
    tracer.assert_called_once_with(controller._Controller__context.breadcrumb_trace)
    assert numeric == [(opaque_trace_correlation(file_id), "publication", 8, 4)] * 4
    details, = emitted
    assert (details["raw"], details["flt"], details["con"], details["omitted"]) == (10_000, 10_000, 10_000, 19_996)
    assert details["origin"] == "rrcc"
    assert details["mem"] == "pps" * 4
    assert details["src"] == details["msrc"] == "pp" * 4
    assert details["join"] == "a" * 4
    assert details["rel"] == "s" * 4
    assert details["sz"] == "p" * 12


def test_status_publication_rechecks_authority_identity_under_model_lock():
    publication = {"publication_id": 2, "model_version": 7}
    model = SimpleNamespace(version=7, published_file=Mock())
    controller = SimpleNamespace(_Controller__model=model, _Controller__scan_authority_snapshot=dict(publication))

    @contextmanager
    def overlapping_publication():
        # A newer identity can be published without changing the model version.
        controller._Controller__scan_authority_snapshot = dict(publication, publication_id=3)
        yield

    controller._Controller__model_lock = overlapping_publication()
    emitter = SimpleNamespace(record=Mock())
    builder = SimpleNamespace(get_local_source_root=Mock(), get_remote_source_root=Mock())
    status = SimpleNamespace(name="root", path_pair_id=None, file_id=ModelFile.build_file_id("root", None))

    status_publication_trace.StatusPublication(
        raw_statuses=[status], filtered_statuses=[], consumed_statuses=[],
        raw_status_id_counts={}, active_status_file_ids=set(), malformed_status_file_ids=set(),
        status_source=None, status_fresh=None, status_healthy=None,
    ).record(emitter, controller, publication, builder)

    model.published_file.assert_not_called()
    builder.get_local_source_root.assert_not_called()
    builder.get_remote_source_root.assert_not_called()
    details = emitter.record.call_args.args[2]
    assert details["pub"] == publication["publication_id"]
    assert details["src"] == details["msrc"] == "uu"
    assert details["rel"] == "u"


def test_status_without_an_encodable_identity_cannot_join_a_model_root():
    publication = {"publication_id": 2, "model_version": 7}
    model = SimpleNamespace(version=7, published_file=Mock())
    controller = SimpleNamespace(
        _Controller__model=model, _Controller__model_lock=Lock(), _Controller__scan_authority_snapshot=publication,
    )
    emitter = SimpleNamespace(record=Mock())
    builder = SimpleNamespace(get_local_source_root=Mock(), get_remote_source_root=Mock())
    name = "surrogate-escape-\udcff"
    status = SimpleNamespace(name=name, path_pair_id=None, file_id=ModelFile.build_file_id(name, None))

    status_publication_trace.StatusPublication(
        raw_statuses=[status], filtered_statuses=[], consumed_statuses=[],
        raw_status_id_counts={}, active_status_file_ids=set(), malformed_status_file_ids=set(),
        status_source=None, status_fresh=None, status_healthy=None,
    ).record(emitter, controller, publication, builder)

    model.published_file.assert_not_called()
    builder.get_local_source_root.assert_not_called()
    details = emitter.record.call_args.args[2]
    assert details["rid"] == details["pair"] == details["mid"] == "u" * 16
    assert details["src"] == details["msrc"] == "uu"
    assert details["rel"] == "u"
