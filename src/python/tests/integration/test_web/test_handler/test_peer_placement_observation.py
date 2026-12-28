"""Verify physical custody alongside the enabled, disabled and failed admin reader."""

import errno
import json
import time
from concurrent.futures import Future, ThreadPoolExecutor

import pytest
from webtest import TestApp as Client

from common.performance_diagnostics import PerformanceDiagnosticsCollector
from controller import Controller, placement_publication
from controller.lftp_operation_owner import LftpStatusPoll
from controller.peer_observation import PeerObservations, observe_peer
from controller.private_move_copy import PrivateMoveCopy
from tests.integration.test_web.test_web_app import BaseTestWebApp
from tests.unittests.test_controller import test_private_copy_controller_isolation as isolation
from web import WebAppBuilder


ADMIN = "/server/admin/performance-diagnostics/v1"
retired_regular = isolation.retired_regular
pytestmark = pytest.mark.skipif(not PrivateMoveCopy.supported(), reason="requires descriptor-anchored copies")


@pytest.fixture
def api(retired_regular):
    controller = retired_regular[0]
    # The scanner fixture constructs its Controller with __new__.
    controller.peer_observations = PeerObservations()
    web = BaseTestWebApp()
    web.setUp()
    try:
        web.context.config.general.performance_diagnostics_enabled = True
        diagnostics = PerformanceDiagnosticsCollector(lambda: web.context.config.general.performance_diagnostics_enabled)
        controller._Controller__context.performance_diagnostics = web.context.performance_diagnostics = diagnostics
        app = WebAppBuilder(web.context, controller, web.auto_queue_persist, web.auth_store).build()
        client = Client(app, extra_environ={"HTTP_AUTHORIZATION": "Bearer " + web.integration_admin_secret})
        yield client, web.context.config.general, diagnostics
    finally:
        web.tearDown()
        web.doCleanups()


@pytest.mark.parametrize("peer_pair", ["pair-a"])
@pytest.mark.parametrize("mode", ["enabled", "disabled", "broken", "expired"])
def test_admin_observes_owned_link_without_selecting_the_result(api, retired_regular, peer_pair, mode, monkeypatch):
    client, config, _ = api
    controller, _, key, source, destination, place, serve = retired_regular
    config.performance_diagnostics_enabled = mode != "disabled"
    ack = client.post_json("/server/admin/model/v1/pairs/pair-a/completion-ack", {"file_id": key}).json
    assert client.get(ADMIN).json["enabled"] is (mode != "disabled")

    def unsupported(*_):
        raise OSError(errno.EINVAL, "unsupported")

    def broken(*_):
        raise RuntimeError("unavailable")

    monkeypatch.setattr(placement_publication, "rename_no_replace", unsupported)
    if mode == "broken":
        monkeypatch.setattr(controller.peer_observations, "append", broken)
        monkeypatch.setattr(controller.peer_observations, "snapshot", broken)
    with controller.decisions.turn():
        assert place(wait=False) is Controller.MoveFromStagingResult.DEFERRED
        job = controller._peer_links._jobs[key]
        deadline = time.monotonic() + 2
        while not controller.decisions._pending:
            assert time.monotonic() < deadline
            time.sleep(.002)
        owner = controller._Controller__lftp_owner
        owner._status = LftpStatusPoll(Future())
        controller.decisions.serve()
        assert not job.future.done()
        owner.discard_status(cancel=True)
    assert source.exists() and not destination.exists()
    serve(expired=mode == "expired")
    job.future.exception(2)
    result = controller._peer_links.finish(key)
    if mode == "expired":
        assert result is Controller.MoveFromStagingResult.DEFERRED
        assert source.read_bytes() == b"selected" and not destination.exists()
    else:
        assert result is Controller.MoveFromStagingResult.COMPLETED
        assert not source.exists() and destination.read_bytes() == b"selected"
    payload = client.get(ADMIN).json
    if mode in ("disabled", "broken"):
        assert "peer_placement" not in payload
        return
    observations = payload["peer_placement"]
    assert observations["process_session"] == ack["process_session"]
    assert source.name not in json.dumps(observations) and peer_pair not in json.dumps(observations)
    events = observations["events"]
    assert all(row["completion_correlation"] == ack["completion_correlation"] for row in events)
    steps = [row["step"] for row in events]
    if mode == "expired":
        assert steps == ["submit", "worker", "prepared", "await_poll", "custody_denied", "harvest"]
        assert events[-2]["lease_ms"] < 0 and events[-1]["result"] == "DEFERRED"
    else:
        assert steps == [
            "submit", "worker", "prepared", "await_poll",
            "committed", "linked", "journal_returned", "harvest",
        ]
        assert events[-1]["result"] == "COMPLETED"
    client.post(ADMIN + "/reset")
    assert not client.get(ADMIN).json["peer_placement"]["events"]


@pytest.mark.parametrize("peer_pair", ["pair-a"])
def test_busy_sampler_drops_observations_and_admin_window_is_bounded(api, retired_regular, peer_pair):
    client, config, diagnostics = api
    controller, _, key, *_ = retired_regular
    assert not client.get(ADMIN).json["peer_placement"]["events"]
    with ThreadPoolExecutor(1) as pool, diagnostics._PerformanceDiagnosticsCollector__lock:
        pool.submit(observe_peer, controller, key, "submit").result(timeout=1)
    assert not client.get(ADMIN).json["peer_placement"]["events"]
    for _ in range(140):
        observe_peer(controller, key, "worker")
    events = client.get(ADMIN).json["peer_placement"]["events"]
    assert [row["sequence"] for row in events] == list(range(13, 141))
    assert "peer_placement" not in client.get(ADMIN + "/export").json
    config.performance_diagnostics_enabled = False
    assert "peer_placement" not in client.get(ADMIN).json
    config.performance_diagnostics_enabled = True
    assert not client.get(ADMIN).json["peer_placement"]["events"]


@pytest.mark.parametrize("peer_pair", ["pair-a"])
def test_admin_observes_candidate_route_on_controller_turn(api, retired_regular, peer_pair):
    client, _, _ = api
    controller, _, key, source, destination, *_ = retired_regular
    ack = client.post_json("/server/admin/model/v1/pairs/pair-a/completion-ack", {"file_id": key}).json
    assert client.get(ADMIN).json["peer_placement"]["events"] == []
    controller._Controller__model_builder.request_rebuild()
    controller._lftp_status.next_poll_at = None
    controller.runtime_turn.run()
    events = client.get(ADMIN).json["peer_placement"]["events"]
    routes = [e for e in events if e["completion_correlation"] == ack["completion_correlation"] and e["step"] == "route"]
    assert routes and routes[0]["retired"] and routes[0]["stored"]
    assert not source.exists() and destination.read_bytes() == b"selected"
