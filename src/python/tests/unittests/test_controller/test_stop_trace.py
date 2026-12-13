from types import SimpleNamespace
from threading import Event
from unittest.mock import Mock, patch

import pytest

from controller import stop_trace


def observe(sampler, trace, name="first"):
    sampler.observe(SimpleNamespace(breadcrumb_trace=trace), 7, "queue_fresh", name,
                    name, "pair", False, "DEFAULT", "/stage", False)


@pytest.mark.parametrize("retire", ["shutdown", "disable", "finish"])
def test_busy_sampler_never_queues_another_read_and_rechecks_lifecycle(retire):
    sampler, trace = stop_trace.BoundarySampler(), Mock()
    trace.is_effectively_enabled.return_value = True
    entered, release = Event(), Event()

    def hold(path, *args):
        entered.set()
        assert release.wait(3)
        return {"exists": True}

    with patch.object(stop_trace, "_facts", side_effect=hold) as read:
        try:
            observe(sampler, trace)
            assert entered.wait(1)
            first = sampler.worker
            observe(sampler, trace, "peer")
            assert sampler.worker is first
            assert read.call_count == 1
            fields = trace.record.call_args.args[2]
            assert fields["file_id"] == "peer" and fields["disk_sample"] == "busy"
            assert fields["temp"] is fields["sidecar"] is None
            if retire == "shutdown":
                sampler.close()
            elif retire == "disable":
                trace.is_effectively_enabled.return_value = False
        finally:
            release.set()
            sampler.worker.join(2)
        assert not first.is_alive()
        if retire == "finish":
            assert read.call_count == trace.record.call_count == 2
            assert trace.record.call_args.args[2]["disk_sample"] == "async"
        else:
            assert read.call_count == trace.record.call_count == 1
            observe(sampler, trace)
            assert sampler.worker is first


def test_observation_failure_cannot_escape_to_commands_or_stream():
    sampler, trace = stop_trace.BoundarySampler(), Mock()
    with patch.object(stop_trace.Thread, "start", side_effect=RuntimeError):
        observe(sampler, trace)
    context = SimpleNamespace(breadcrumb_trace=trace)
    stop_trace.stream(context, Mock(side_effect=RuntimeError), "send", None, None)
    trace.record.assert_not_called()
