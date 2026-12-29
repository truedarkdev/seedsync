"""Read the same server-side stream that owns subscription and dequeue."""

from concurrent.futures import ThreadPoolExecutor
import json
from threading import Event
from unittest.mock import patch
from wsgiref.util import setup_testing_defaults

import bottle
import pytest

from common import PerformanceDiagnosticsCollector
from controller.observed_lock import HOLD_LIMIT_NS
from model import ModelFile
from tests.unittests.test_controller.test_default_mirror_handoff import _default_mirror_controller
from tests.unittests.test_controller.test_progress_lock_coverage import _reader
from web.handler.model_api import ModelApiHandler, ScopedModelListener, SummaryModelListener


def _open(owner, kind):
    env = {}
    setup_testing_defaults(env)
    bottle.request.bind(env)
    bottle.response.bind()
    handler = ModelApiHandler(owner)
    stream = (handler._ModelApiHandler__handle_stream("one") if kind == "scoped"
              else handler._ModelApiHandler__handle_summary_stream())
    return stream, next(stream)


def _publish(owner):
    row = ModelFile("private-fixture", False)
    row.path_pair_id = "one"
    owner._Controller__model.add_file(row)


@pytest.mark.parametrize("kind", ["scoped", "summary"])
def test_stream_registration_dequeue_and_close_are_reader_waits(tmp_path, kind):
    metrics = PerformanceDiagnosticsCollector(lambda: True)
    generation = metrics.duration_generation()
    with _default_mirror_controller(tmp_path, diagnostics=metrics) as fixture, ThreadPoolExecutor(1) as pool:
        owner = fixture[0]
        read = _reader(owner, metrics)
        reads = owner.get_model_page_and_add_listener.__self__
        history = owner.lock_observations
        original = history.start
        entered = Event()

        def observe(*args):
            wait = original(*args)
            if wait is not None and wait.delivery_phase is not None:
                entered.set()
            return wait

        def held(lock, name, phase, operation):
            entered.clear()
            with lock, patch.object(history, "start", side_effect=observe):
                future = pool.submit(operation)
                assert entered.wait(2)
                live = read()["controller_locks"]
                assert not future.done()
                wait, = [w for w in live["waits"] if w["sequence"] in live["active_wait_sequences"]]
                assert wait["sequence"] in live["delivery_wait_sequences"]
                assert wait["delivery_phase"] == kind + "_" + phase
                assert wait["lock"] == name and wait["role"] == "other"
                assert wait["writer_turn_ns"] is None and wait["submitted_ns"] is None
                assert "held:" in wait["initial_owner"]["site"]
                # Exercise the exact overdue calculation without sleeping for a second.
                overdue = history.snapshot(generation, [], 1)
                assert next(w for w in overdue["waits"] if w["sequence"] == wait["sequence"])["overdue"]
                assert "private-fixture" not in json.dumps(live)
                assert not live["progress"] and not live["render_publications"]
                # The same mutex does not gate ordinary detached page reads.
                assert owner.get_model_page("one", 10)["model_version"] >= 0
            value = future.result(3)
            sample = read()["controller_locks"]
            assert not sample["active_wait_sequences"]
            result, = [w for w in sample["waits"] if w["sequence"] == wait["sequence"]]
            assert result["wait_us"] > 0 and result["result"] == "acquired"
            assert result["initial_owner"]["end_ns"] is not None
            return value

        stream, initial = held(reads._registrations, "model_subscriptions", "register", lambda: _open(owner, kind))
        assert ("model-page" if kind == "scoped" else "model-summary") in initial
        listener_type = ScopedModelListener if kind == "scoped" else SummaryModelListener
        listener, = [item.listener for item in reads._subscriptions.values() if isinstance(item.listener, listener_type)]
        mutex = getattr(listener, "_" + listener_type.__name__ + "__lock")
        _publish(owner)
        changed = held(mutex, "sse_" + kind, "dequeue", lambda: next(stream))
        assert ("model-invalidate" if kind == "scoped" else "model-summary") in changed
        held(reads._registrations, "model_subscriptions", "close", stream.close)
        assert id(listener) not in reads._subscriptions
        assert len(read()["controller_locks"]["delivery_wait_sequences"]) == 3
        metrics.reset()
        assert not read()["controller_locks"]["delivery_wait_sequences"]


@pytest.mark.parametrize("mode", ["disabled", "failed", "bystander"])
def test_subscription_evidence_does_not_change_stream_delivery(tmp_path, mode):
    metrics = PerformanceDiagnosticsCollector(lambda: mode != "disabled")
    generation = metrics.duration_generation()
    with _default_mirror_controller(tmp_path, diagnostics=metrics) as fixture, ThreadPoolExecutor(1) as pool:
        owner = fixture[0]
        reads = owner.get_model_page_and_add_listener.__self__
        history = owner.lock_observations
        observed = Event()
        original = history.start

        def observe(*args):
            observed.set()
            if mode == "failed":
                raise RuntimeError("unavailable")
            return original(*args)

        with patch.object(history, "start", side_effect=observe):
            with reads._registrations:
                operation = (lambda: reads.add_model_listener(SummaryModelListener())) if mode == "bystander" else (
                    lambda: _open(owner, "scoped"))
                future = pool.submit(operation)
                assert observed.wait(2)
            result = future.result(3)
        if mode == "bystander":
            listener, = [item.listener for item in reads._subscriptions.values()
                         if isinstance(item.listener, SummaryModelListener)]
            reads.remove_model_listener(listener)
            listener.close()
            stream, initial = pool.submit(_open, owner, "scoped").result(3)
        else:
            stream, initial = result
        assert "model-page" in initial
        _publish(owner)
        assert "model-invalidate" in pool.submit(next, stream).result(3)
        pool.submit(stream.close).result(3)
        report = history.snapshot(generation, [], HOLD_LIMIT_NS)
        assert not report["delivery_wait_sequences"]
        assert bool(report["waits"]) == (mode == "bystander")
