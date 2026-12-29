"""Exercise render observation delivery through a controller turn and the real collector."""

from contextlib import contextmanager, nullcontext
import json
from logging import getLogger
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from common.breadcrumb_trace import BreadcrumbTraceCollector
from common.performance_diagnostics import (
    DURATION_CONTROLLER_RENDER_DRAIN, DURATION_MODEL_UPDATE, PerformanceDiagnosticsCollector,
)
from controller.model_render_trace import ModelRenderTrace
from controller.render_diagnostics import record_render, render_observations
from controller.runtime_turn import CommandPhases, RuntimeTurn, RuntimeTurnWork


def test_publication_signature_work_leaves_the_turn_and_preserves_coalescing():
    collector = BreadcrumbTraceCollector(lambda: True, max_entries=32)
    emitter = collector.create_emitter()
    trace = ModelRenderTrace(getLogger(__name__))
    trace.set_emitter(emitter)
    from threading import get_ident
    producer = get_ident()
    calls = []
    encode = json.dumps

    def observe(*args, **kwargs):
        if get_ident() == producer:
            calls.append(inside)
        return encode(*args, **kwargs)

    try:
        details = {"live_state": "default", "candidate_version": 1, "live_version": 4}
        with patch.object(json, "dumps", side_effect=observe):
            inside = True
            with render_observations():
                for version in (1, 2):
                    trace.persist_file("model_live_publication", "first", dict(details, live_version=version))
                trace.persist_file("model_live_publication", "second", details)
                trace.persist_file("model_candidate", "first", details)
                trace.persist_file("model_live_publication", "first", dict(details, live_state="downloaded"))
                inside = False
        assert calls and not any(calls)
        entries = collector.snapshot()["entries"]
        assert len(entries) == 4
        assert sorted(row["repeat_count"] for row in entries) == [1, 1, 1, 2]
        assert len({row["corr_id"] for row in entries}) == 2
        assert {row["details"]["live_state"] for row in entries} == {"default", "downloaded"}
    finally:
        collector.close(timeout=2)


@pytest.mark.parametrize("mode", ["enabled", "disabled", "failed", "interrupted"])
def test_render_diagnostics_leave_state_before_ingress(mode):
    collector = BreadcrumbTraceCollector(lambda: mode != "disabled", max_entries=32)
    emitter = collector.create_emitter()
    trace = ModelRenderTrace(getLogger(__name__))
    trace.set_emitter(emitter)
    order = []
    now = [0.0]
    metrics = PerformanceDiagnosticsCollector(lambda: True, monotonic_fn=lambda: now[0])

    @contextmanager
    def transaction():
        order.append("acquired")
        try:
            yield
        finally:
            order.append("released")

    def render(publications, replies):
        trace.persist_file("model_candidate", "example", {"candidate_state": "default"})
        order.append("applied")
        if mode == "interrupted":
            raise ValueError("update interrupted")
        trace.persist_file("model_live_publication", "example", {"live_state": "downloaded"})
        replies.append(lambda: order.append("replied"))
        publications.append(lambda: order.append("published"))

    original = emitter.record_observation

    def observe(*args):
        order.append("ingress")
        now[0] += 0.125
        if mode == "failed":
            raise OSError("collector unavailable")
        return original(*args)

    turn = RuntimeTurn(
        Mock(), CommandPhases(Mock(), Mock(), Mock()), RuntimeTurnWork(Mock(), Mock(), render, Mock(), Mock()),
        context=lambda: SimpleNamespace(performance_diagnostics=metrics),
        persist=lambda: SimpleNamespace(controller_update=transaction),
        poll_correlation=lambda: None, logger=getLogger(__name__),
    )
    try:
        with patch.object(emitter, "record_observation", side_effect=observe), \
                patch("controller.render_diagnostics.time_ns", return_value=1234567890000000):
            if mode == "interrupted":
                with pytest.raises(ValueError, match="update interrupted"):
                    turn.run()
                assert order == ["acquired", "applied", "released", "ingress"]
            else:
                turn.run()
                assert order == ["acquired", "applied", "released", "replied", "published"] + (
                    [] if mode == "disabled" else ["ingress", "ingress"]
                )
        metrics.record_sample({}, close_window_at=1.0)
        window = metrics.snapshot()["samples"][-1]["stage_window"]["metrics"]
        assert window[DURATION_MODEL_UPDATE]["total_wall_seconds"] == 0
        assert window[DURATION_CONTROLLER_RENDER_DRAIN]["count"] == int(mode != "disabled")
        assert window[DURATION_CONTROLLER_RENDER_DRAIN]["total_wall_seconds"] == order.count("ingress") * 0.125
        entries = collector.snapshot()["entries"]
        if mode in ("enabled", "interrupted"):
            assert [row["message"] for row in entries] == ["model_candidate", "model_live_publication"][:order.count("ingress")]
            assert all(row["created_ms"] == 1234567890 for row in entries)
        else:
            assert not entries
    finally:
        collector.close(timeout=2)


def test_nested_turns_flush_in_order_at_the_bound_without_dropping_records():
    collector = BreadcrumbTraceCollector(lambda: True, max_entries=32)
    emitter = collector.create_emitter()
    try:
        with patch("controller.render_diagnostics._LIMIT", 2), render_observations():
            with render_observations():
                for index in range(3):
                    record_render(emitter, "root_default_decision", {"index": index})
            assert [row["details"]["index"] for row in collector.snapshot()["entries"]] == [0, 1]
        assert [row["details"]["index"] for row in collector.snapshot()["entries"]] == [0, 1, 2]
    finally:
        collector.close(timeout=2)


@pytest.mark.parametrize("mode", ["disabled", "enabled", "write_failure"])
def test_durable_writer_cannot_change_peer_queue_or_progress(tmp_path, mode):
    from controller import Controller
    from model import ModelFile
    from tests.unittests.test_controller.test_independent_download_updates import _downloads, _drive, _status, _submit

    path = tmp_path / "trace"
    path.mkdir(mode=0o700)
    collector = BreadcrumbTraceCollector(lambda: mode != "disabled", durable_enabled=True, durable_path=str(path))
    try:
        if mode != "disabled":
            collector.record("controller", "ready")
            assert collector.flush_durable(timeout=2)
            if mode == "write_failure":
                spool = collector._BreadcrumbTraceCollector__durable_spool
                handle = spool._BreadcrumbDurableSpool__file_handle
                spool._BreadcrumbDurableSpool__file_handle = Mock(wraps=handle)
                spool._BreadcrumbDurableSpool__file_handle.write.side_effect = OSError("writer unavailable")
        with _downloads(tmp_path) as controller:
            controller._Controller__context.breadcrumb_trace = collector
            controller._Controller__model_builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
            controller._Controller__persist.downloaded_file_names.add(ModelFile.build_file_id("previous", "one"))
            controller._Controller__updater.sync_persist_to_all_builders()
            controller._Controller__model_builder.request_rebuild()
            controller.runtime_turn.run()
            key = ModelFile.build_file_id("peer", "one")
            queued = _submit(controller, Controller.Command.Action.QUEUE, key)
            _drive(controller, lambda: queued)
            assert queued == ["ok"]
            for progress in (10, 40):
                controller._lftp_status.refresh_at()
                controller._Controller__lftp.status.return_value = [_status(1, "one", progress)]
                controller.runtime_turn.run()
                assert controller._Controller__model.get_file(key).state == ModelFile.State.DOWNLOADING
                assert controller.get_model_root_updates("one", [key])["records"][0]["transferred_size"] == progress
    finally:
        collector.close(timeout=3)
    health = collector.durable_snapshot()
    if mode == "write_failure":
        assert health["writer_failures"] and health["partial_write_failures"] and health["lost"]
    elif mode == "enabled":
        assert health["written"] == health["accepted"] and not health["lost"]
        rows = [json.loads(line) for line in (path / "breadcrumbs.jsonl").read_bytes().splitlines()]
        messages = {row.get("message") for row in rows}
        assert {"model_candidate", "model_live_publication"} <= messages
    else:
        assert not health["accepted"]


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("saturated", [False, True])
def test_wide_render_delivery_cannot_hold_a_peer_turn(tmp_path, pair, saturated):
    from itertools import count
    from threading import Event, get_ident
    from time import monotonic
    from controller import Controller
    from model import ModelFile
    from tests.unittests.test_controller.test_independent_download_updates import _downloads, _drive, _status, _submit

    collector = BreadcrumbTraceCollector(lambda: True, max_entries=4096)
    emitter = collector.create_emitter()
    original = emitter.record_observation
    entered, release = Event(), Event()
    sender = []
    observed = []

    def hold(stamp, source, message, details, metadata):
        if message == "model_candidate" and not entered.is_set():
            sender.append(get_ident())
            entered.set()
            release.wait(5)
        if message in ("model_candidate", "model_live_publication"):
            observed.append((message, metadata["corr_id"], stamp))
        return original(stamp, source, message, details, metadata)

    emitter.record_observation = hold
    try:
        with _downloads(tmp_path) as controller, patch(
                "controller.render_diagnostics.time_ns", new=count(1_750_000_000_000_000_000).__next__), \
                (patch("controller.render_diagnostics._LIMIT", 512) if saturated else nullcontext()):
            context = controller._Controller__context
            context.breadcrumb_trace = collector
            diagnostics = context.performance_diagnostics = PerformanceDiagnosticsCollector(lambda: True)
            controller._Controller__model_builder.set_stop_resume_trace_breadcrumb(emitter)
            markers = {ModelFile.build_file_id(f"previous-{i}", "one") for i in range(160)}
            controller._Controller__persist.downloaded_file_names.update(markers)
            controller._Controller__updater.sync_persist_to_all_builders()
            controller._Controller__model_builder.request_rebuild()
            try:
                controller.runtime_turn.run()
                assert entered.wait(2)
                assert sender != [get_ident()]
                if saturated:
                    for _ in range(3):
                        controller._Controller__model_builder.request_rebuild()
                        controller.runtime_turn.run()
                    assert diagnostics.snapshot()["counters"]["render_observer_overflow"] > 0
                key = ModelFile.build_file_id("peer", pair)
                queued = _submit(controller, Controller.Command.Action.QUEUE, key)
                _drive(controller, lambda: queued)
                assert queued == ["ok"]
                for progress in (10, 30, 60):
                    controller._lftp_status.next_poll_at = None
                    controller._Controller__lftp.status.return_value = [_status(1, pair, progress)]
                    controller.runtime_turn.run()
                    assert controller.get_model_root_updates(pair, [key])["records"][0]["transferred_size"] == progress
                assert not observed
            finally:
                release.set()
        # Shutdown joins the detached observations before the collector closes.
        for event in ("model_candidate", "model_live_publication"):
            assert len({key for name, key, _ in observed if name == event}) == len(markers)
        assert [stamp for _, _, stamp in observed] == sorted(stamp for _, _, stamp in observed)
        diagnostics.record_sample({}, close_window_at=monotonic())
        metrics = diagnostics.snapshot()["samples"][-1]["stage_window"]["metrics"]
        assert metrics["render_observer_delivery"]["count"] >= 1
        assert metrics["render_observer_fallback"]["count"] == 0
    finally:
        collector.close(timeout=3)


@pytest.mark.parametrize("failure", ["launch", "observer", "policy", "none"])
def test_wide_render_preserves_the_turn_error_and_obeys_delivery_policy(failure):
    from threading import Event
    from controller.render_diagnostics import RenderDelivery

    delivery = RenderDelivery()
    collector = BreadcrumbTraceCollector(lambda: True, max_entries=32)
    emitter = collector.create_emitter()
    send = emitter.record_observation
    entered, release = Event(), Event()

    def hold(stamp, source, message, details, metadata):
        if details["id"] == 0:
            if failure == "observer":
                raise OSError("observer unavailable")
            if failure == "policy":
                entered.set()
                if not release.wait(5):
                    return "disabled"
        return send(stamp, source, message, details, metadata)

    emitter.record_observation = hold
    try:
        launch = patch("controller.render_diagnostics.Thread", side_effect=OSError("cannot start"))
        with patch("controller.render_diagnostics._BULK", 2), (launch if failure == "launch" else nullcontext()):
            with pytest.raises(ValueError, match="turn failed"):
                with render_observations(delivery=delivery):
                    for index in range(3):
                        record_render(emitter, "root_default_decision", {"id": index})
                    raise ValueError("turn failed")
        if failure == "policy":
            assert entered.wait(2)
            collector.apply_policy({"default": "off"})
        release.set()
        delivery.close()
        entries = collector.snapshot()["entries"]
        expected = {"policy": [], "observer": [1, 2]}.get(failure, [0, 1, 2])
        assert [row["details"]["id"] for row in entries] == expected
    finally:
        release.set()
        delivery.close()
        collector.close(timeout=2)


@pytest.mark.parametrize("probe", ["available", "failed", "raced"])
def test_saturated_render_rejects_before_encoding_and_keeps_critical_capacity(probe):
    from common import breadcrumb_trace as trace

    collector = BreadcrumbTraceCollector(lambda: True, max_entries=8)
    emitter = collector.create_emitter()
    try:
        # Without a collector drain the process queue stays full until snapshot.
        for n in range(8):
            assert emitter.record("model_builder", "model_candidate", {"index": n}) == "enqueued"
        lane = collector._BreadcrumbTraceCollector__normal_external_records
        check = {"failed": OSError("pressure unavailable"), "raced": lambda: False, "available": lane.full}
        with patch.object(lane, "full", side_effect=check[probe]), \
                patch.object(trace, "_bounded_ingress_record", wraps=trace._bounded_ingress_record) as encode:
            with render_observations():
                for index in range(25):
                    record_render(emitter, "model_candidate", {"index": index})
                record_render(emitter, "model_live_publication", {"password": "unpublished"}, level="error")
            assert encode.call_count == (1 if probe == "available" else 26)
        health = collector.performance_diagnostic_health_snapshot()["ingress"]
        assert health["normal_queue_full"] == health["normal_rejected"] == 25
        assert health["critical_rejected"] == 0
        assert collector.ingress_snapshot()["critical_pending"] == 1
        collector.snapshot()
        assert emitter.record_observation(42, "model_builder", "model_candidate", {"index": 31}, {}) == "enqueued"
        assert any(row["message"] == "model_candidate" and row["details"].get("index") == 31
                   for row in collector.snapshot()["entries"])
    finally:
        collector.close(timeout=3)


@pytest.mark.parametrize("enabled", [False, True])
def test_bulk_fallback_records_its_own_cost_without_changing_delivery(enabled):
    from controller.render_diagnostics import RenderDelivery
    from time import monotonic

    metrics = PerformanceDiagnosticsCollector(lambda: enabled)
    delivery = RenderDelivery()
    collector = BreadcrumbTraceCollector(lambda: True, max_entries=8)
    try:
        emitter = collector.create_emitter()
        with patch("controller.render_diagnostics._BULK", 2), \
                patch("controller.render_diagnostics.Thread", side_effect=RuntimeError("busy")), \
                render_observations(delivery=delivery, diagnostics=metrics):
            for index in range(3):
                record_render(emitter, "model_candidate", {"index": index})
        assert [row["details"]["index"] for row in collector.snapshot()["entries"]] == [0, 1, 2]
        if enabled:
            metrics.record_sample({}, close_window_at=monotonic())
            sample = metrics.snapshot()["samples"][-1]["stage_window"]["metrics"]
            assert sample["render_observer_fallback"]["count"] == 1
            assert sample["render_observer_delivery"]["count"] == 0
    finally:
        delivery.close()
        collector.close(timeout=3)


@pytest.mark.parametrize("change", ["full", "drained", "unknown", "policy"])
def test_saturated_publications_only_encode_reachable_keys(change):
    from controller import render_diagnostics

    collector = BreadcrumbTraceCollector(lambda: True, max_entries=8)
    emitter = collector.create_emitter()
    accepted = []
    original = emitter.record_observation

    def observe(stamp, source, message, details, metadata):
        result = original(stamp, source, message, details, metadata)
        if result == "enqueued" and "index" in details:
            accepted.append(details["index"])
        return result

    trace = ModelRenderTrace(getLogger(__name__))
    trace.set_emitter(emitter)
    try:
        for i in range(8):
            assert emitter.record("model_builder", "model_candidate", {"seed": i}) == "enqueued"
        emitter.record_observation = observe
        lane = collector._BreadcrumbTraceCollector__normal_external_records
        full = lane.full
        probes = []

        def pressure():
            probes.append(True)
            if len(probes) == 4:
                if change == "drained":
                    collector.snapshot()
                elif change == "unknown":
                    raise OSError("no pressure reading")
                elif change == "policy":
                    collector.apply_policy({"rules": {"lifecycle.persist": "off"}})
            return full()

        with patch.object(lane, "full", side_effect=pressure), patch.object(
            render_diagnostics, "coalesce_key", wraps=render_diagnostics.coalesce_key,
        ) as encode, render_observations():
            for i in range(128):
                trace.persist_file("model_candidate", f"subject-{i}", {"index": i})
                if i == 63:
                    record_render(emitter, "model_candidate", {"critical": True}, level="error")
        health = collector.performance_diagnostic_health_snapshot()["ingress"]
        expected = {"full": 128, "drained": 120, "unknown": 128, "policy": 4}[change]
        assert health["normal_queue_full"] == health["normal_rejected"] == expected
        assert health["critical_rejected"] == 0
        assert collector.ingress_snapshot()["critical_pending"] == 1
        if change != "policy":
            assert encode.call_count < 20
        # Inspect actual ingress. The two retention lanes drain independently
        # and a later critical entry can displace an accepted normal entry.
        assert accepted == (list(range(3, 11)) if change == "drained" else [])
        collector.close(timeout=3)
        assert collector.ingress_snapshot()["shutdown_leftovers"] == 0
    finally:
        collector.close(timeout=3)


def test_turn_overflow_reuses_the_sender_and_preserves_every_record():
    from threading import Event
    from controller.render_diagnostics import RenderDelivery

    delivery = RenderDelivery()
    collector = BreadcrumbTraceCollector(lambda: True, max_entries=32)
    emitter = collector.create_emitter()
    send = emitter.record_observation
    entered, release = Event(), Event()

    def hold(stamp, source, message, details, metadata):
        if details["id"] == 0:
            entered.set()
            release.wait(5)
        return send(stamp, source, message, details, metadata)

    emitter.record_observation = hold
    try:
        with patch("controller.render_diagnostics._BULK", 2), patch("controller.render_diagnostics._LIMIT", 2):
            with render_observations(delivery=delivery):
                for index in range(3):
                    record_render(emitter, "root_default_decision", {"id": index})
                assert entered.wait(2)
            # One batch is in flight and one more fits. Further observations
            # still use the same emitter if the backlog reaches its bound.
            with render_observations(delivery=delivery):
                record_render(emitter, "root_default_decision", {"id": 3})
            with render_observations(delivery=delivery):
                record_render(emitter, "root_default_decision", {"id": 4})
            release.set()
        delivery.close()
        received = [entry["details"]["id"] for entry in collector.snapshot()["entries"]]
        assert sorted(received) == list(range(5))
        assert [index for index in received if index != 4] == list(range(4))
    finally:
        release.set()
        delivery.close()
        collector.close(timeout=2)


@pytest.mark.parametrize("policy", ["enabled", "disabled", "closed", "metrics_error"])
def test_full_render_backlog_never_sends_normal_batches_on_the_controller(policy):
    from threading import Event, get_ident
    from controller.render_diagnostics import RenderDelivery

    delivery = RenderDelivery()
    collector = BreadcrumbTraceCollector(lambda: True, max_entries=64)
    metrics = PerformanceDiagnosticsCollector(lambda: True)
    emitter = collector.create_emitter()
    send = emitter.record_observation
    entered, release = Event(), Event()
    owner = get_ident()
    inline = []

    def hold(stamp, source, message, details, metadata):
        if get_ident() == owner:
            inline.append(details["id"])
        elif not entered.is_set():
            entered.set()
            release.wait(5)
        return send(stamp, source, message, details, metadata)

    def publish(first, count):
        with render_observations(delivery=delivery, diagnostics=metrics):
            for index in range(first, first + count):
                record_render(emitter, "model_candidate", {"id": index})

    try:
        emitter.record_observation = hold
        with patch("controller.render_diagnostics._BULK", 2), patch("controller.render_diagnostics._LIMIT", 4):
            publish(0, 4)
            assert entered.wait(2)
            publish(4, 3)
            if policy == "disabled":
                collector.apply_policy({"default": "off"})
            elif policy == "closed":
                collector.close(timeout=2)
            elif policy == "metrics_error":
                metrics.increment = Mock(side_effect=RuntimeError("measurement failed"))
            # One slot left for wide turns. The excess must not wait for the sender.
            publish(7, 4)
            publish(11, 4)
            assert not inline
            if policy in ("disabled", "closed"):
                assert metrics.snapshot()["counters"]["render_observer_overflow"] == 0
                assert not collector.ingress_snapshot()["normal_rejected_count"]
                return
            # A small handoff still fits. Errors keep their ordinary priority.
            publish(15, 1)
            with render_observations(delivery=delivery, diagnostics=metrics):
                for index in range(16, 20):
                    record_render(emitter, "model_candidate", {"id": index}, level="error")
            health = collector.performance_diagnostic_health_snapshot()["ingress"]
            assert health["normal_rejected"] == 7 and health["normal_queue_full"] == 0
            assert health["critical_rejected"] == 0
            if policy == "enabled":
                assert metrics.snapshot()["counters"]["render_observer_overflow"] == 7
        release.set()
        delivery.close()
        # The sender can finish before the multiprocessing feeder has delivered its last batch.
        collector.close(timeout=3)
        entries = collector.snapshot()["entries"]
        assert sorted(row["details"]["id"] for row in entries) == [*range(8), *range(15, 20)]
        assert collector.ingress_snapshot()["normal_rejected_count"] == 7
        assert collector.ingress_snapshot()["shutdown_leftovers"] == 0
    finally:
        release.set()
        delivery.close()
        collector.close(timeout=3)
